package io.github.ap3008.orka.core.internal;

import java.time.Instant;
import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * The operator's half of the store: which keys are on hold. All times come from the store's own
 * clock, and every method is safe to call from several threads.
 */
public interface OperatorStore {

  /** Whether ORKA still retries a held key on its own. */
  enum State {
    WAITING,
    NEEDS_ATTENTION
  }

  /**
   * A key on hold and its oldest held event. It contains a customer's key and an error text, which
   * may contain customer data too, so never log it. That includes its {@code toString}.
   *
   * @param keyHash identifies the key in its partition, also for an event without a key
   * @param key null for an event without a key, which is alone in its hold (ADR 0003)
   * @param heldEvents how many events are held for the key
   * @param oldestPosition the position of the oldest held event
   * @param oldestHeldAt when ORKA stored that event; not Kafka's timestamp, which the producer can
   *     set to anything
   * @param attempts how many times that event has failed, counted from the operator's last retry if
   *     there was one
   * @param nextAttempt when the key is or was due, or null if it needs attention
   * @param error the class and message of that event's last failure, or null if it hasn't failed
   * @param running whether a worker has a live lease on the key
   */
  @SuppressWarnings("ArrayRecordComponent")
  record HeldKey(
      GroupPartition partition,
      byte[] keyHash,
      byte @Nullable [] key,
      State state,
      long heldEvents,
      long oldestPosition,
      Instant oldestHeldAt,
      int attempts,
      @Nullable Instant nextAttempt,
      @Nullable String error,
      boolean running) {}

  /**
   * Lists held keys of a group and topic, by partition and key hash. Never makes an owner or a
   * worker wait.
   *
   * <p>A key that stays on hold is on exactly one page, even if other holds come and go between two
   * calls.
   *
   * @param onlyNeedsAttention leaves out the keys that ORKA still retries on its own
   * @param after the last key of the page before, even if it is no longer on hold; or null for the
   *     first page
   * @param limit the most keys to return, 1 or more; if there are fewer, this is the last page
   */
  List<HeldKey> list(
      String group, String topic, boolean onlyNeedsAttention, @Nullable HeldKey after, int limit);
}
