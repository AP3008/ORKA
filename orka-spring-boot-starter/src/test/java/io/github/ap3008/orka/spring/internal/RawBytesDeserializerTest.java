package io.github.ap3008.orka.spring.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.nio.ByteBuffer;
import java.util.List;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;

/** The errors of ADR 0006, without a Kafka: each is kept next to the raw bytes. */
class RawBytesDeserializerTest {

  private static final byte[] NOT_A_LONG = "sam".getBytes(UTF_8);

  private final Headers headers = new RecordHeaders().add("trace", new byte[] {1});

  @Test
  void keepsAnUnreadableKeyAndStillReadsTheValue() {
    var key = new RawBytesDeserializer<>(new LongDeserializer(), true);
    var value = new RawBytesDeserializer<>(new StringDeserializer(), false);

    assertNull(key.deserialize("payments", headers, ByteBuffer.wrap(NOT_A_LONG)));
    assertEquals("5", value.deserialize("payments", headers, ByteBuffer.wrap("5".getBytes(UTF_8))));

    var parts = RawPartsHeader.takeOrStart(headers);
    assertEquals(ByteBuffer.wrap(NOT_A_LONG), parts.rawKey.bytes());
    assertArrayEquals(NOT_A_LONG, parts.rawKey.error().getData());
    assertNull(parts.rawValue.error());
    assertEquals(List.of(headers.toArray()), parts.headers);
  }

  @Test
  void keepsTheReplacementThatTheAppChoseForAnUnreadableValue() {
    var spring = new ErrorHandlingDeserializer<>(new LongDeserializer());
    spring.setFailedDeserializationFunction(failure -> -1L);

    var value = new RawBytesDeserializer<>(spring, false);
    assertEquals(-1L, value.deserialize("payments", headers, ByteBuffer.wrap(NOT_A_LONG)));

    assertNull(RawPartsHeader.takeOrStart(headers).rawValue.error());
    assertNotNull(headers.lastHeader(KafkaUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER));
  }
}
