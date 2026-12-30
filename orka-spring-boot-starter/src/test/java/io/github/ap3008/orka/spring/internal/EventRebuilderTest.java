package io.github.ap3008.orka.spring.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.testing.InMemoryHoldStore;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.AcknowledgingConsumerAwareMessageListener;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;

class EventRebuilderTest {

  /**
   * G1 and ADR 0001. Today's Kafka always sends a leader epoch and one of the first two types, so
   * only this test covers the last case.
   */
  @ParameterizedTest
  @CsvSource({"CREATE_TIME, 7", "LOG_APPEND_TIME, 0", "NO_TIMESTAMP_TYPE,"})
  @SuppressWarnings("unchecked")
  void aRetryHasTheTimestampTypeAndLeaderEpochOfTheFirstRun(
      TimestampType type, @Nullable Integer leaderEpoch) throws Exception {
    var seen = new ArrayList<ConsumerRecord<String, String>>();
    var settings = new ContainerProperties("payments");
    settings.setGroupId("group");
    settings.setMessageListener(
        (AcknowledgingConsumerAwareMessageListener<String, String>)
            (record, acknowledgment, consumer) -> {
              seen.add(record);
              if (seen.size() == 1) {
                throw new IllegalStateException("boom");
              }
            });
    var deserializer = new StringDeserializer();
    var factory =
        new ProxyFactory(new DefaultKafkaConsumerFactory<>(Map.of(), deserializer, deserializer));
    factory.setProxyTargetClass(true);
    var container =
        new ConcurrentMessageListenerContainer<>(
            (ConsumerFactory<String, String>) factory.getProxy(), settings);
    var store = new InMemoryHoldStore();
    var listener = OrderedRetryListener.wrap(container, "handle", store);
    var headers = new RecordHeaders();
    new RawBytesDeserializer<>(deserializer, false)
        .deserialize("payments", headers, ByteBuffer.wrap(new byte[] {'1'}));

    listener.onMessage(
        new ConsumerRecord<>(
            "payments",
            0,
            5,
            1234,
            type,
            -1,
            1,
            null,
            "1",
            headers,
            Optional.ofNullable(leaderEpoch)),
        null,
        mock(Consumer.class));
    var partition = new GroupPartition("group", "payments", 0);
    try (var events = new EventRebuilder<>(container, listener)) {
      events.run(partition, store.heldEvent(partition, 5).orElseThrow().event());
    }

    assertEquals(2, seen.size());
    assertEquals(type, seen.get(1).timestampType());
    assertEquals(Optional.ofNullable(leaderEpoch), seen.get(1).leaderEpoch());
  }
}
