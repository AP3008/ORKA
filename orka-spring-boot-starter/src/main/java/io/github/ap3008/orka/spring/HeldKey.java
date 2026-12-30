package io.github.ap3008.orka.spring;

import java.time.Instant;
import org.jspecify.annotations.Nullable;

/**
 * A key on hold and its oldest held event, as {@link OrkaOperations#list} found them.
 *
 * <p><b>Protect it.</b> It contains a customer's key and an error text, which may contain customer
 * data too. {@link #toString} leaves out the id, the key and the error, but turning this record
 * into JSON does not.
 *
 * <p>A replay, which is when someone moves the consumer group's progress backwards, can put an
 * older event in front of the one that failed. The key then still waits or needs attention as
 * before, but its oldest event has no attempts and no error yet.
 *
 * @param id identifies the key in the calls of {@link OrkaOperations}, also for an event without a
 *     key. It can be used in a URL as it is. It is neither secret nor anonymous: it contains the
 *     group, the topic and a hash of the key, and a short customer number can be guessed from its
 *     hash.
 * @param group the consumer group
 * @param topic the topic
 * @param partition the number of the partition
 * @param key the key's bytes as they were in Kafka, or null for an event without a key, which is
 *     alone in its hold
 * @param needsAttention whether ORKA no longer retries the key on its own and waits for an operator
 * @param heldEvents how many events are held for the key
 * @param oldestPosition the position (Kafka's offset) of the oldest held event, for {@link
 *     OrkaOperations#skip}
 * @param oldestHeldAt when ORKA stored that event; not Kafka's timestamp, which the producer can
 *     set to anything
 * @param attempts how many times that event has failed, counted from the operator's last retry if
 *     there was one
 * @param nextAttempt when the key is or was due, or null if it needs attention
 * @param error the class and message of that event's last failure, or null if it hasn't failed
 * @param running whether ORKA is retrying the key right now
 */
@SuppressWarnings("ArrayRecordComponent")
public record HeldKey(
    String id,
    String group,
    String topic,
    int partition,
    byte @Nullable [] key,
    boolean needsAttention,
    long heldEvents,
    long oldestPosition,
    Instant oldestHeldAt,
    int attempts,
    @Nullable Instant nextAttempt,
    @Nullable String error,
    boolean running) {

  /** Leaves out the id, the key and the error, so that logging this shows no customer data. */
  @Override
  public String toString() {
    return "HeldKey[group=%s, topic=%s, partition=%d, oldestPosition=%d, heldEvents=%d, needsAttention=%b]"
        .formatted(group, topic, partition, oldestPosition, heldEvents, needsAttention);
  }
}
