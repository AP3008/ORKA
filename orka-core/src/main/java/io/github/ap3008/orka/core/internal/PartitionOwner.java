package io.github.ap3008.orka.core.internal;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * Decides what happens to each event that arrives on one partition, for as long as this instance
 * owns it.
 *
 * <p>Not thread-safe: one object belongs to one assignment of one partition, and only the thread
 * that consumes that partition may use it. Objects for different partitions share nothing but the
 * store.
 */
public final class PartitionOwner {

  /**
   * Runs the application's handler for one event. Throws {@link UnreadableEventException} if the
   * event can't even be given to it.
   */
  @FunctionalInterface
  public interface Handler {
    void handle() throws Exception;
  }

  /**
   * Learns what is worth telling the team. Every method runs on the thread that consumes the
   * partition and must not throw.
   */
  @FunctionalInterface
  public interface Listener {

    /**
     * The partition holds at least 80% of the events it may hold. Called once by each owner, and
     * again only after the owner has counted less than 80%.
     */
    void almostFull(GroupPartition partition, int heldEvents);

    /**
     * Someone moved progress back, and the store now knows about it. Not called for a replay that
     * this owner only goes on with.
     *
     * @param from the saved progress
     * @param until the position of the event that ends the replay
     */
    default void replayStarted(GroupPartition partition, long from, long until) {}

    /**
     * Workers may claim the partition's keys again. The replay may have been started by another
     * owner.
     *
     * @param position the event that ended the replay, or the saved progress if that was already
     *     past the end when this owner took over
     */
    default void replayEnded(GroupPartition partition, long position) {}
  }

  /**
   * What a handler threw.
   *
   * @param error its class and message, in a form that every store can keep; may contain customer
   *     data, so never log it
   */
  record Failure(String error, boolean unreadable) {

    /**
     * How long to wait before the event runs again, or null if its key needs attention.
     *
     * @param attempts how many times the event has failed, this time included
     */
    @Nullable Duration delay(RetrySettings settings, int attempts) {
      return unreadable ? null : settings.delayAfter(attempts);
    }
  }

  private static final int ERROR_LENGTH = 1_000;

  private final HoldStore store;
  private final GroupPartition partition;
  private final LongConsumer saveProgress;
  private final RetrySettings settings;
  private final Listener listener;

  /** 80% of the limit, rounded up. */
  private final int almostFullAt;

  private final long epoch;
  private final Set<Long> storedPositions;

  /**
   * The hashes of all keys that may be on hold. A key goes in before its hold is stored, because
   * the hold can exist even if the store's answer is lost.
   */
  private final Set<ByteBuffer> heldKeys = new HashSet<>();

  /**
   * How many events the partition holds, as far as this owner knows. Workers only lower the real
   * number, so it is counted again before anything depends on it.
   */
  private int heldEvents;

  private boolean reportedAlmostFull;

  /** Null if the partition is not replaying. */
  private @Nullable Long replayUntil;

  private PartitionOwner(
      HoldStore store,
      GroupPartition partition,
      LongConsumer saveProgress,
      RetrySettings settings,
      Listener listener,
      long epoch,
      HoldStore.Takeover takeover) {
    this.store = store;
    this.partition = partition;
    this.saveProgress = saveProgress;
    this.settings = settings;
    this.listener = listener;
    this.almostFullAt = (int) Math.ceilDiv(settings.maxHeldPerPartition() * 4L, 5);
    this.epoch = epoch;
    this.storedPositions = Set.copyOf(takeover.storedPositions());
    takeover.heldKeys().forEach(key -> heldKeys.add(ByteBuffer.wrap(key)));
    this.replayUntil = takeover.replayUntil();
    updateHeldEvents(takeover.heldEvents());
  }

  /**
   * Takes over a partition that was just assigned. Until this returns, no event of the partition
   * may be handled.
   *
   * @param savedProgress reads the position Kafka delivers from; called once, after no earlier
   *     owner can store events any more
   * @param saveProgress saves progress up to, not including, a position; returns only once Kafka
   *     has it, and throws if that failed
   * @throws FallbackException if the store or reading progress fails; the partition is not ready,
   *     so try again
   * @throws PartitionLostException if another owner has taken over meanwhile
   */
  public static PartitionOwner takeOver(
      HoldStore store,
      GroupPartition partition,
      LongSupplier savedProgress,
      LongConsumer saveProgress,
      RetrySettings settings,
      Listener listener) {
    return orFallback(
        () -> {
          long epoch = store.raiseEpoch(partition);
          long from = savedProgress.getAsLong();
          var takeover = store.takeOver(partition, epoch, from);
          Long until = takeover.replayUntil();
          if (until != null && takeover.previousReplayUntil() == null) {
            listener.replayStarted(partition, from, until);
          } else if (until == null && takeover.previousReplayUntil() != null) {
            listener.replayEnded(partition, from);
          }
          return new PartitionOwner(
              store, partition, saveProgress, settings, listener, epoch, takeover);
        },
        "Could not take over " + partition);
  }

  /**
   * Handles, holds or skips the next event. When this returns, the event is done and the next one
   * may be offered. Anything the handler throws holds the event, except {@link OutOfMemoryError},
   * which is passed on. So is any {@link Error} from the store or from saving progress.
   *
   * <p>If this event is the last one of a replay, workers may claim the partition's keys again once
   * this returns. Progress must not be saved past the event before that.
   *
   * @throws FallbackException if progress or the store fails, or the event must be held and the
   *     partition is at its limit and not replaying; offer the same event again
   * @throws PartitionLostException if another owner has taken over; this call stored nothing,
   *     unless it was about to end a replay
   */
  public void arrived(RawEvent event, Handler handler) {
    handleHoldOrSkip(event, handler);
    if (replayUntil != null && event.position() >= replayUntil) {
      endReplay(event.position());
      replayUntil = null;
      listener.replayEnded(partition, event.position());
    }
  }

  /**
   * Lets the workers go on. Progress is saved first, up to the event that ends the replay and not
   * past it, for two reasons. Kafka refuses that if this instance has lost the partition, and then
   * the real owner's replay must go on. And once progress is there, an instance that takes over
   * sees no event stored past it, so it can't find the same replay again without this owner
   * noticing.
   */
  private void endReplay(long position) {
    orFallback(
        () -> {
          saveProgress.accept(position);
          store.endReplay(partition, epoch);
          return true;
        },
        "Could not end the replay of " + partition);
  }

  private void handleHoldOrSkip(RawEvent event, Handler handler) {
    if (storedPositions.contains(event.position())) {
      return;
    }
    byte[] keyHash = keyHash(event);
    var heldKey = ByteBuffer.wrap(keyHash);
    if (heldKeys.contains(heldKey)) {
      boolean needsRoom = countIfAlmostFull(keyHash, event);
      if (needsRoom) {
        refuseIfFull(event);
      }
      if (afterSavingProgress(event, () -> store.append(partition, epoch, keyHash, event))) {
        if (needsRoom) {
          updateHeldEvents(heldEvents + 1);
        }
        return;
      }
      heldKeys.remove(heldKey);
    }
    var failure = failureOf(handler);
    if (failure != null) {
      countIfAlmostFull(keyHash, event);
      refuseIfFull(event);
      var firstRetry = failure.delay(settings, 1);
      afterSavingProgress(
          event,
          () -> {
            heldKeys.add(heldKey);
            store.hold(partition, epoch, keyHash, event, failure.error(), firstRetry);
            return true;
          });
      updateHeldEvents(heldEvents + 1);
    }
  }

  /**
   * Counts in the store if one more event would make the partition almost full. As long as that is
   * so, it counts before every event to be held, so that a refusal and a report are never based on
   * an old number.
   *
   * @return false if appending the event is sure to add nothing, because its key is no longer on
   *     hold, or because it was stored by a call whose answer was lost
   */
  private boolean countIfAlmostFull(byte[] keyHash, RawEvent event) {
    if (heldEvents + 1 < almostFullAt) {
      return true;
    }
    var count =
        orFallback(
            () -> store.count(partition, epoch, keyHash, event),
            "Could not count the held events of " + partition);
    updateHeldEvents(count.heldEvents());
    return count.wouldAppend();
  }

  /**
   * During a replay nothing is refused. Workers wait until it is over, so a full partition could
   * never make room and would stop for good (ADR 0010).
   */
  private void refuseIfFull(RawEvent event) {
    if (replayUntil == null && heldEvents >= settings.maxHeldPerPartition()) {
      throw new FallbackException(
          "Could not hold the event at position "
              + event.position()
              + " of "
              + partition
              + ", which holds "
              + heldEvents
              + " events and may hold "
              + settings.maxHeldPerPartition());
    }
  }

  private void updateHeldEvents(int held) {
    heldEvents = held;
    boolean report = held >= almostFullAt && !reportedAlmostFull;
    reportedAlmostFull = held >= almostFullAt;
    if (report) {
      listener.almostFull(partition, held);
    }
  }

  /** Runs the handler. Returns null if it succeeded. */
  static @Nullable Failure failureOf(Handler handler) {
    try {
      handler.handle();
      return null;
    } catch (OutOfMemoryError e) {
      throw e;
    } catch (UnreadableEventException e) {
      var cause = e.getCause();
      return new Failure(storable(describe(cause == null ? e : cause)), true);
    } catch (Throwable failure) {
      return new Failure(storable(describe(failure)), false);
    }
  }

  /**
   * PostgreSQL can't store NUL characters. Encoding turns each half of a broken surrogate pair into
   * a question mark, which includes a pair that was cut in two.
   */
  private static String storable(String error) {
    String text = error.replace("\0", "");
    String cut = text.substring(0, Math.min(text.length(), ERROR_LENGTH));
    return new String(cut.getBytes(UTF_8), UTF_8);
  }

  /** The message is the application's own code, and may throw too. The event must still be held. */
  private static String describe(Throwable failure) {
    String type = failure.getClass().getName();
    try {
      String message = failure.getMessage();
      return message == null ? type : type + ": " + message;
    } catch (OutOfMemoryError e) {
      throw e;
    } catch (Throwable broken) {
      return type;
    }
  }

  private boolean afterSavingProgress(RawEvent event, Supplier<Boolean> storing) {
    return orFallback(
        () -> {
          saveProgress.accept(event.position());
          return storing.get();
        },
        "Could not hold the event at position " + event.position() + " of " + partition);
  }

  private static <T> T orFallback(Supplier<T> call, String message) {
    try {
      return call.get();
    } catch (PartitionLostException e) {
      throw e;
    } catch (RuntimeException e) {
      throw new FallbackException(message, e);
    }
  }

  private byte[] keyHash(RawEvent event) {
    byte[] key = event.key();
    var input =
        key != null
            ? ByteBuffer.allocate(1 + key.length).put((byte) 1).put(key)
            : ByteBuffer.allocate(1 + Integer.BYTES + Long.BYTES)
                .put((byte) 0)
                .putInt(partition.partition())
                .putLong(event.position());
    try {
      return MessageDigest.getInstance("SHA-256").digest(input.array());
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("Every Java platform has SHA-256", e);
    }
  }
}
