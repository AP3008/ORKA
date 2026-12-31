package io.github.ap3008.orka.core.internal;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import org.jspecify.annotations.Nullable;

/**
 * Keeps holds and held events. Each method is one transaction of its own: it does all of its work
 * or none. All times come from the store's own clock. Every method must be safe to call from
 * several threads.
 *
 * <p>Every method that takes an epoch first checks it, in the same transaction, and throws {@link
 * PartitionLostException} if a newer owner has taken over. Any other exception means that the store
 * failed, and that the caller can't know whether the transaction took effect.
 *
 * <p>Until the transaction of {@link #append} or {@link #hold} ends, nobody else can take over the
 * partition or lift the key's hold (ADR 0008).
 *
 * <p>A call for a partition waits until every earlier call by the same owner has taken effect or
 * can no longer do so, or it fails. Otherwise a hold whose answer was lost could appear after the
 * owner was told there is none.
 */
public interface HoldStore {

  /**
   * What a new owner needs to know.
   *
   * @param heldKeys the hashes of all keys on hold
   * @param storedPositions the positions of all stored events at or after the saved progress,
   *     whatever their state; in a replay, without the handled ones, which run again
   * @param heldEvents how many events of the partition are held; handled and skipped events don't
   *     count
   * @param replayUntil the position that the owner must pass before it calls {@link #endReplay}, or
   *     null if the partition is not replaying
   * @param previousReplayUntil the same position as it was before this takeover. Null together with
   *     a {@code replayUntil} means that this takeover started the replay; the other way round, it
   *     ended one
   */
  record Takeover(
      List<byte[]> heldKeys,
      Set<Long> storedPositions,
      int heldEvents,
      @Nullable Long replayUntil,
      @Nullable Long previousReplayUntil) {}

  /**
   * How full a partition is, and whether one event would add to that.
   *
   * @param heldEvents how many events of the partition are held now
   * @param wouldAppend whether {@link #append} would store the event: its key is on hold, and the
   *     event isn't stored yet
   */
  record Count(int heldEvents, boolean wouldAppend) {}

  /**
   * Makes the caller the partition's owner. From now on, no earlier owner can store anything.
   *
   * @return the epoch that identifies this owner; higher than any earlier owner's
   */
  long raiseEpoch(GroupPartition partition);

  /**
   * Loads what the new owner needs, and finds out whether the partition is replaying.
   *
   * <p>If an event is stored past the saved progress, someone moved progress back, and the
   * partition is replaying until the highest stored position. An event stored exactly at the saved
   * progress proves nothing, because a crash leaves one there. A replay that an earlier owner
   * didn't finish goes on, unless the saved progress is already past its end.
   *
   * <p>If the partition is replaying, this also deletes the handled events at or after the saved
   * progress, so that they run again, and takes every lease of the partition away. Held and skipped
   * events stay. Workers claim no key of the partition until the replay ends (ADR 0009).
   *
   * @param savedProgress must be read after {@link #raiseEpoch} returned. Otherwise another owner
   *     could have saved progress and stored events since, which would look like a replay
   */
  Takeover takeOver(GroupPartition partition, long epoch, long savedProgress);

  /**
   * Lets workers claim the partition's keys again. Does nothing if it is not replaying.
   *
   * <p>The caller has passed the end of the replay and saved progress up to that event or a later
   * one.
   */
  void endReplay(GroupPartition partition, long epoch);

  /** Counts the partition's held events. Stores nothing. */
  Count count(GroupPartition partition, long epoch, byte[] keyHash, RawEvent event);

  /**
   * Stores an event behind the others of its key, if the key is on hold.
   *
   * <p>The caller has saved progress up to this event, so storing it also deletes the partition's
   * handled events before it.
   *
   * @return true if the event is stored, now or by an earlier call, whatever its state; false if it
   *     isn't and its key is not on hold, in which case nothing was stored
   */
  boolean append(GroupPartition partition, long epoch, byte[] keyHash, RawEvent event);

  /**
   * Stores an event whose first attempt failed, and puts its key on hold if it isn't yet. A hold
   * that exists stays as it is. If the event is already stored, whatever its state, nothing
   * changes: a hold with no held event behind it could never be lifted.
   *
   * <p>The caller has saved progress up to this event, so storing it also deletes the partition's
   * handled events before it.
   *
   * @param error the class and message of the failure, at most 1,000 characters and without NUL
   *     characters; may contain customer data, so never log it
   * @param firstRetry how long from now a new hold is due; or null if its key needs attention, so
   *     that no worker claims it
   */
  void hold(
      GroupPartition partition,
      long epoch,
      byte[] keyHash,
      RawEvent event,
      String error,
      @Nullable Duration firstRetry);
}
