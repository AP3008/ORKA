package io.github.ap3008.orka.core.internal;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * The operator's half of the store: which keys are on hold, retries on demand, and skips. All times
 * come from the store's own clock, and every method is safe to call from several threads.
 */
public interface OperatorStore {

  /** Whether ORKA still retries a held key on its own. */
  enum State {
    WAITING,
    NEEDS_ATTENTION
  }

  /** What a retry on demand did. */
  enum Retry {
    /** The key is due now. */
    DUE,
    /** Nothing changed, because a worker has a live lease on the key. */
    RUNNING,
    /** Nothing changed, because the key is not on hold (any more). */
    NOT_ON_HOLD
  }

  /**
   * A key on hold and its oldest held event. It contains a customer's key and an error text, which
   * may contain customer data too, so never log it. That includes its {@code toString}.
   *
   * <p>A replay can put an older event in front of the one that failed. The key then still waits or
   * needs attention as before, but its oldest event has no attempts and no error yet.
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
   *     first page. Only its partition and key hash count
   * @param limit the most keys to return, 1 or more; if there are fewer, this is the last page
   */
  List<HeldKey> list(
      String group, String topic, boolean onlyNeedsAttention, @Nullable HeldKey after, int limit);

  /**
   * How many keys of a group and topic are on hold.
   *
   * @param keys 1 or more
   */
  record HoldCount(String group, String topic, long keys) {}

  /**
   * Counts the held keys of every group and topic that has any, in no particular order. Never makes
   * an owner or a worker wait.
   */
  List<HoldCount> countHolds();

  /**
   * Makes a held key due now, also if it needs attention, and sets the attempts of its oldest held
   * event back to 0. The error of the last failure stays. A key that is already due keeps its place
   * among the due keys.
   *
   * <p>While the partition is replaying, the key becomes due too, but no worker claims it before
   * the replay is over.
   *
   * <p>A live lease is never taken away. An expired one is lost, so the result of a worker that
   * still has it is not recorded and can't undo this. As after any lost lease, that worker's event
   * may run twice.
   */
  Retry retry(GroupPartition partition, byte[] keyHash);

  /**
   * Does the same as {@link #retry} for every key of a group and topic that was on hold when this
   * was called. Unlike {@link #retry} it uses several transactions, so that no owner or worker
   * waits for all of the keys. If it throws, some keys may be due already. Repeating it is
   * harmless.
   *
   * @return how many keys are due now because of this call, without those that were running, which
   *     are left alone
   */
  int retryAll(String group, String topic);

  /**
   * Skips a key's oldest held event: records that it will never be handled, and who decided that,
   * why and when. It never runs again, not even in a replay. The key's next held event is due now,
   * as after {@link #retry}. If there is none, the hold is lifted.
   *
   * <p>A live lease is never taken away. An expired one is lost, so the result of a worker that
   * still has it is not recorded.
   *
   * <p>Any exception but {@link SkipRefusedException} means that the store failed, and that the
   * caller can't know whether the event is skipped. Repeating the call never skips another event.
   * If the first call took effect, the second is refused, because the event is no longer its key's
   * oldest held event or the key is no longer on hold. While the next event is running or the
   * partition is replaying, that is the reason given instead.
   *
   * @param position the event's position, for example from {@link HeldKey#oldestPosition}
   * @param operator the operator's name, kept forever; not blank, and without NUL characters, which
   *     PostgreSQL can't store: the call then fails each time and skips nothing
   * @param reason why the event is skipped, kept forever; the same rules apply
   * @throws SkipRefusedException if the name or the reason is blank, the key is not on hold, a
   *     worker has a live lease on it, the partition is replaying, or the event is not the key's
   *     oldest held event; nothing changed
   */
  void skip(
      GroupPartition partition, byte[] keyHash, long position, String operator, String reason);

  /**
   * Wipes the contents of every event, of any group and topic, that was skipped at least this long
   * ago: key, key hash, value, headers, timestamp and its type, leader epoch and error text. Its
   * position stays, so that it never runs again, and so does the record of who skipped it, why and
   * when (ADR 0005).
   *
   * <p>Like {@link #retryAll} it uses several transactions, and repeating it is harmless. It leaves
   * out events that another call is wiping right now.
   *
   * @param retention more than 0
   * @throws IllegalArgumentException if the retention is 0 or less
   */
  void wipeSkipped(Duration retention);
}
