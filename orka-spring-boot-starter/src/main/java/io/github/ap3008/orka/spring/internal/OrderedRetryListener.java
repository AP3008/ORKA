package io.github.ap3008.orka.spring.internal;

import java.util.Objects;
import java.util.Properties;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.jspecify.annotations.Nullable;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.listener.AcknowledgingConsumerAwareMessageListener;
import org.springframework.kafka.listener.adapter.AbstractDelegatingMessageListenerAdapter;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.kafka.support.serializer.SerializationUtils;

/**
 * Sits between the container and the application's listener. One instance can serve several
 * consumer threads, so it keeps no state.
 */
final class OrderedRetryListener<K, V>
    extends AbstractDelegatingMessageListenerAdapter<
        AcknowledgingConsumerAwareMessageListener<K, V>>
    implements AcknowledgingConsumerAwareMessageListener<K, V> {

  private OrderedRetryListener(AcknowledgingConsumerAwareMessageListener<K, V> delegate) {
    super(delegate);
  }

  /**
   * Wraps the container's listener and marks its consumer properties for {@link
   * ConsumerFactoryDecorator} with the name of its method. The properties are copied first, because
   * containers may share them.
   *
   * <p>The null checks make Spring find an error that {@link #putErrorBack} put back if an error
   * handler delivers the same record object again.
   */
  @SuppressWarnings("unchecked")
  static <K, V> void wrap(AbstractMessageListenerContainer<K, V> container, String method) {
    var settings = container.getContainerProperties();
    container.setupMessageListener(
        new OrderedRetryListener<>(
            (AcknowledgingConsumerAwareMessageListener<K, V>)
                Objects.requireNonNull(settings.getMessageListener())));
    var consumerProperties = (Properties) settings.getKafkaConsumerProperties().clone();
    consumerProperties.setProperty(ConsumerFactoryDecorator.MARKER, method);
    settings.setKafkaConsumerProperties(consumerProperties);
    settings.setCheckDeserExWhenKeyNull(true);
    settings.setCheckDeserExWhenValueNull(true);
  }

  @Override
  public void onMessage(
      ConsumerRecord<K, V> record,
      @Nullable Acknowledgment acknowledgment,
      @Nullable Consumer<?, ?> consumer) {
    var parts = RawPartsHeader.take(record);
    if (parts != null) {
      putErrorBack(parts.rawKey, record.headers());
      putErrorBack(parts.rawValue, record.headers());
      failIfUnreadable(parts.rawValue, record.headers());
      failIfUnreadable(parts.rawKey, record.headers());
    }
    delegate.onMessage(record, acknowledgment, consumer);
  }

  /** Restores Spring's own error header, from which a dead letter recoverer takes the bytes. */
  private static void putErrorBack(RawPartsHeader.@Nullable Part part, Headers headers) {
    if (part != null && part.error() != null) {
      var error = part.error();
      var cause = error.getCause() instanceof Exception original ? original : error;
      SerializationUtils.deserializationException(headers, error.getData(), cause, error.isKey());
    }
  }

  /** Fails the way Spring does for its own {@code ErrorHandlingDeserializer}. */
  private static void failIfUnreadable(RawPartsHeader.@Nullable Part part, Headers headers) {
    if (part != null && part.error() != null) {
      var error = part.error();
      var others = new RecordHeaders(headers.toArray());
      others.remove(
          error.isKey()
              ? KafkaUtils.KEY_DESERIALIZER_EXCEPTION_HEADER
              : KafkaUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER);
      error.setHeaders(others);
      throw error;
    }
  }
}
