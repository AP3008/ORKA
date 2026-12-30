package io.github.ap3008.orka.spring.internal;

import static java.util.Objects.requireNonNull;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.RawEvent;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.Deserializer;
import org.jspecify.annotations.Nullable;
import org.springframework.aop.framework.AopProxyUtils;
import org.springframework.beans.DirectFieldAccessor;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.support.KafkaHeaders;

/**
 * Gives held events to the application's listener, rebuilt so that the handler can't tell a retry
 * from the first run, except by two fields of the record that aren't stored: the timestamp type is
 * always {@code CREATE_TIME}, and the leader epoch is missing. Has deserializers of its own,
 * because they aren't safe to share, so each worker needs its own instance.
 */
final class EventRebuilder<K, V> implements AutoCloseable {

  /** As on the first run, because Kafka has delivered the event only once. */
  private static final byte[] FIRST_DELIVERY = {0, 0, 0, 1};

  private final AbstractMessageListenerContainer<K, V> container;
  private final OrderedRetryListener<K, V> listener;
  private final List<Deserializer<?>> own = new ArrayList<>();
  private @Nullable Deserializer<K> keyDeserializer;
  private @Nullable Deserializer<V> valueDeserializer;

  EventRebuilder(
      AbstractMessageListenerContainer<K, V> container, OrderedRetryListener<K, V> listener) {
    this.container = container;
    this.listener = listener;
  }

  /**
   * Rebuilds the event and runs the handler for it. Creates the deserializers only when the first
   * event comes, because most workers may never have one.
   */
  void run(GroupPartition partition, RawEvent event) throws Exception {
    if (keyDeserializer == null || valueDeserializer == null) {
      createDeserializers();
    }
    var headers = new RecordHeaders();
    event.headers().forEach(header -> headers.add(header.name(), header.value()));
    var key = read(requireNonNull(keyDeserializer), partition.topic(), headers, event.key());
    var value = read(requireNonNull(valueDeserializer), partition.topic(), headers, event.value());
    addSpringsHeaders(headers);
    listener.retry(
        new ConsumerRecord<>(
            partition.topic(),
            partition.partition(),
            event.position(),
            event.timestamp(),
            TimestampType.CREATE_TIME,
            size(event.key()),
            size(event.value()),
            key,
            value,
            headers,
            Optional.empty()));
  }

  /** Like Kafka, calls no deserializer for a missing key or value. */
  @SuppressWarnings("NullAway")
  private static <T> T read(
      Deserializer<T> deserializer, String topic, Headers headers, byte @Nullable [] bytes) {
    return bytes == null ? null : deserializer.deserialize(topic, headers, ByteBuffer.wrap(bytes));
  }

  private static int size(byte @Nullable [] bytes) {
    return bytes == null ? ConsumerRecord.NULL_SIZE : bytes.length;
  }

  /** The headers that the container adds to every record, in its order. */
  private void addSpringsHeaders(Headers headers) {
    if (container.getContainerProperties().isDeliveryAttemptHeader()) {
      headers.add(KafkaHeaders.DELIVERY_ATTEMPT, FIRST_DELIVERY.clone());
    }
    var listenerInfo = container.getListenerInfo();
    if (listenerInfo != null) {
      headers.add(KafkaHeaders.LISTENER_INFO, listenerInfo);
    }
  }

  /** {@link UnsupportedSettings} has refused every other kind of factory. */
  @SuppressWarnings("unchecked")
  private void createDeserializers() {
    var factory =
        (DefaultKafkaConsumerFactory<K, V>)
            requireNonNull(
                AopProxyUtils.getSingletonTarget(ConsumerFactoryDecorator.factoryOf(container)));
    var configs = new HashMap<>(factory.getConfigurationProperties());
    var overrides = container.getContainerProperties().getKafkaConsumerProperties();
    overrides.stringPropertyNames().forEach(name -> configs.put(name, overrides.getProperty(name)));
    overrides.forEach((name, value) -> configs.put((String) name, value));
    configs.remove(ConsumerFactoryDecorator.MARKER);
    configs.put(ConsumerConfig.GROUP_ID_CONFIG, requireNonNull(container.getGroupId()));
    boolean configure =
        Boolean.TRUE.equals(
            new DirectFieldAccessor(factory).getPropertyValue("configureDeserializers"));

    keyDeserializer = create(factory::getKeyDeserializer, configure, configs, true);
    valueDeserializer = create(factory::getValueDeserializer, configure, configs, false);
  }

  /**
   * Creates what one more consumer of the listener would get. A supplier that returns the same
   * instance twice means that the application gave Spring one instance. All consumers share that
   * one, and configure and close it, so a worker only uses it. It must be safe to use from several
   * threads.
   */
  @SuppressWarnings("ReferenceEquality")
  private <T> Deserializer<T> create(
      Supplier<@Nullable Deserializer<T>> supplier,
      boolean configure,
      Map<String, Object> configs,
      boolean isKey) {
    var given = supplier.get();
    if (given != null && given == supplier.get()) {
      return new RawBytesDeserializer<>(given, isKey);
    }
    RawBytesDeserializer<T> created;
    if (given == null) {
      var setting =
          isKey
              ? ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG
              : ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG;
      configs.put(
          RawBytesDeserializer.ORIGINAL_PREFIX + setting, requireNonNull(configs.get(setting)));
      created = new RawBytesDeserializer<>();
    } else {
      created = new RawBytesDeserializer<>(given, isKey);
    }
    own.add(created);
    if (given == null || configure) {
      created.configure(configs, isKey);
    }
    return created;
  }

  @Override
  public void close() {
    own.forEach(Deserializer::close);
  }
}
