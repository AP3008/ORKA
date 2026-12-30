package io.github.ap3008.orka.core.internal;

import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * One event exactly as Kafka delivered it. The arrays are not copied, so nobody may change them.
 * Two events are equal only if they share the same arrays.
 *
 * @param timestamp milliseconds since the epoch, as Kafka reports it
 * @param timestampType Kafka's own name for what set the timestamp, for example {@code
 *     LogAppendTime}; stored unchecked, because an event that can't be stored stops its partition
 * @param leaderEpoch null if Kafka didn't report one
 * @param headers in their original order; names may repeat
 */
@SuppressWarnings("ArrayRecordComponent")
public record RawEvent(
    long position,
    long timestamp,
    String timestampType,
    @Nullable Integer leaderEpoch,
    byte @Nullable [] key,
    byte @Nullable [] value,
    List<Header> headers) {

  public RawEvent {
    headers = List.copyOf(headers);
  }

  /** One header of an event. */
  public record Header(String name, byte @Nullable [] value) {}
}
