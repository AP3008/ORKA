package io.github.ap3008.orka.core.internal;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.function.LongConsumer;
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

  /** Runs the application's handler for one event. */
  @FunctionalInterface
  public interface Handler {
    void handle() throws Exception;
  }

  private static final Duration FIRST_RETRY = Duration.ofSeconds(1);

  private final HoldStore store;
  private final GroupPartition partition;
  private final LongConsumer saveProgress;
  private final long epoch;
  private final Set<Long> storedPositions;

  /**
   * The hashes of all keys that may be on hold. A key goes in before its hold is stored, because
   * the hold can exist even if the store's answer is lost.
   */
  private final Set<ByteBuffer> heldKeys = new HashSet<>();

  private PartitionOwner(
      HoldStore store,
      GroupPartition partition,
      LongConsumer saveProgress,
      HoldStore.Takeover takeover) {
    this.store = store;
    this.partition = partition;
    this.saveProgress = saveProgress;
    this.epoch = takeover.epoch();
    this.storedPositions = Set.copyOf(takeover.storedPositions());
    takeover.heldKeys().forEach(key -> heldKeys.add(ByteBuffer.wrap(key)));
  }

  /**
   * Takes over a partition that was just assigned. Until this returns, no event of the partition
   * may be handled.
   *
   * @param savedProgress the position Kafka delivers from
   * @param saveProgress saves progress up to, not including, a position; returns only once Kafka
   *     has it, and throws if that failed
   * @throws FallbackException if the store fails; the partition is not ready, so try again
   */
  public static PartitionOwner takeOver(
      HoldStore store, GroupPartition partition, long savedProgress, LongConsumer saveProgress) {
    var takeover =
        orFallback(
            () -> store.takeOver(partition, savedProgress), "Could not take over " + partition);
    return new PartitionOwner(store, partition, saveProgress, takeover);
  }

  /**
   * Handles, holds or skips the next event. When this returns, the event is done and the next one
   * may be offered. Anything the handler throws holds the event, except {@link OutOfMemoryError},
   * which is passed on. So is any {@link Error} from the store or from saving progress.
   *
   * @throws FallbackException if progress or the store fails; offer the same event again
   * @throws PartitionLostException if another owner has taken over; this call stored nothing
   */
  public void arrived(RawEvent event, Handler handler) {
    if (storedPositions.contains(event.position())) {
      return;
    }
    byte[] keyHash = keyHash(event);
    var heldKey = ByteBuffer.wrap(keyHash);
    if (heldKeys.contains(heldKey)) {
      if (afterSavingProgress(event, () -> store.append(partition, epoch, keyHash, event))) {
        return;
      }
      heldKeys.remove(heldKey);
    }
    var error = errorOf(handler);
    if (error != null) {
      afterSavingProgress(
          event,
          () -> {
            heldKeys.add(heldKey);
            store.hold(partition, epoch, keyHash, event, error, FIRST_RETRY);
            return true;
          });
    }
  }

  /** Runs the handler. Returns the class and message of what it threw, or null if it succeeded. */
  private static @Nullable String errorOf(Handler handler) {
    try {
      handler.handle();
      return null;
    } catch (OutOfMemoryError e) {
      throw e;
    } catch (Throwable failure) {
      return describe(failure);
    }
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
