package io.github.ap3008.orka.spring.internal;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.AcknowledgingConsumerAwareMessageListener;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.SerializationUtils;

class OrderedRetryListenerTest {

  private static final LogAccessor LOG = new LogAccessor(OrderedRetryListenerTest.class);

  /** Without both, a dead letter would lose the key or the value (ADR 0006). */
  @Test
  void leavesTheBytesOfAnUnreadableKeyAndValueForTheErrorHandler() {
    var record = new ConsumerRecord<Long, Long>("payments", 0, 0, null, null);
    var key = new RawBytesDeserializer<>(new LongDeserializer(), true);
    var value = new RawBytesDeserializer<>(new LongDeserializer(), false);
    key.deserialize("payments", record.headers(), ByteBuffer.wrap(new byte[] {1}));
    value.deserialize("payments", record.headers(), ByteBuffer.wrap(new byte[] {2}));

    var thrown =
        assertThrows(
            DeserializationException.class, () -> wrappedListener().onMessage(record, null, null));

    assertFalse(thrown.isKey());
    assertArrayEquals(
        new byte[] {1}, bytesIn(record, KafkaUtils.KEY_DESERIALIZER_EXCEPTION_HEADER));
    assertArrayEquals(
        new byte[] {2}, bytesIn(record, KafkaUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER));
    assertEquals(
        List.of(KafkaUtils.KEY_DESERIALIZER_EXCEPTION_HEADER),
        Stream.of(thrown.getHeaders().toArray()).map(Header::key).toList());
  }

  private static byte[] bytesIn(ConsumerRecord<?, ?> record, String header) {
    return SerializationUtils.getExceptionFromHeader(record, header, LOG).getData();
  }

  @SuppressWarnings("unchecked")
  private static AcknowledgingConsumerAwareMessageListener<Long, Long> wrappedListener() {
    var settings = new ContainerProperties("payments");
    settings.setMessageListener(
        (AcknowledgingConsumerAwareMessageListener<Long, Long>)
            (record, acknowledgment, consumer) -> {});
    var factory = new DefaultKafkaConsumerFactory<Long, Long>(Map.of());
    var container = new ConcurrentMessageListenerContainer<>(factory, settings);
    OrderedRetryListener.wrap(container, "handle");
    return (AcknowledgingConsumerAwareMessageListener<Long, Long>)
        container.getContainerProperties().getMessageListener();
  }
}
