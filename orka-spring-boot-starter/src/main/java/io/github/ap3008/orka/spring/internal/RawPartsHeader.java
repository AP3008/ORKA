package io.github.ap3008.orka.spring.internal;

import java.nio.ByteBuffer;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.record.TimestampType;
import org.jspecify.annotations.Nullable;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.serializer.DeserializationException;

/**
 * Carries the raw parts of one event: references to its raw key, raw value and original headers,
 * and why they could not be read, if so. It travels from the deserializers to the listener as an
 * extra header of the record.
 */
final class RawPartsHeader implements Header {

  private static final Set<String> ADDED_BY_SPRING =
      Set.of(KafkaHeaders.DELIVERY_ATTEMPT, KafkaHeaders.LISTENER_INFO);

  /** The headers before any deserializer changed them. */
  final List<Header> headers;

  /** Null if the event has no key. */
  @Nullable Part rawKey;

  /** Null if the event has no value. */
  @Nullable Part rawValue;

  /** Raw bytes, not copied, and why they could not be read, if so. */
  record Part(ByteBuffer bytes, @Nullable DeserializationException error) {}

  private RawPartsHeader(Stream<Header> headers) {
    this.headers = headers.toList();
  }

  /** Removes the raw parts from the headers, or starts new ones from headers not yet read. */
  static RawPartsHeader takeOrStart(Headers headers) {
    var attached = remove(headers);
    return attached != null ? attached : new RawPartsHeader(Stream.of(headers.toArray()));
  }

  /**
   * Removes the raw parts from a record. Kafka calls no deserializer if key and value are both
   * null, so nothing is attached then and the raw parts are made here. Kafka's own records have a
   * timestamp type, but one made with the short constructor doesn't. Neither does an event in the
   * message format from before Kafka 0.10. If such an event has no key and no value, the two look
   * the same, and it is refused too.
   *
   * @return null if the raw parts are missing, which happens when a {@code RecordInterceptor}
   *     returns another record without the headers
   */
  static @Nullable RawPartsHeader take(ConsumerRecord<?, ?> record) {
    var attached = remove(record.headers());
    if (attached != null
        || record.key() != null
        || record.value() != null
        || record.timestampType() == TimestampType.NO_TIMESTAMP_TYPE
        || record.serializedKeySize() != ConsumerRecord.NULL_SIZE
        || record.serializedValueSize() != ConsumerRecord.NULL_SIZE) {
      return attached;
    }
    return new RawPartsHeader(
        Stream.of(record.headers().toArray())
            .filter(header -> !ADDED_BY_SPRING.contains(header.key())));
  }

  private static @Nullable RawPartsHeader remove(Headers headers) {
    for (Iterator<Header> all = headers.iterator(); all.hasNext(); ) {
      if (all.next() instanceof RawPartsHeader parts) {
        all.remove();
        return parts;
      }
    }
    return null;
  }

  @Override
  public String key() {
    return "orka_rawParts";
  }

  @Override
  public byte @Nullable [] value() {
    return null;
  }
}
