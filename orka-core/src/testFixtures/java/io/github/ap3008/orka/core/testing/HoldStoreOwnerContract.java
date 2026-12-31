package io.github.ap3008.orka.core.testing;

import static java.util.stream.Collectors.toSet;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.OperatorStore;
import io.github.ap3008.orka.core.internal.PartitionLostException;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.core.internal.RawEvent.Header;
import java.time.Duration;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/**
 * What a partition's owner needs from every {@link HoldStore}. Extend it and supply the store,
 * which must be empty for each test, and the hooks that see or do what the owner's half of the
 * interface can't.
 */
public abstract class HoldStoreOwnerContract {

  private static final GroupPartition PARTITION = new GroupPartition("payments", "transfers", 0);
  private static final byte[] SAM = {1, 1};
  private static final byte[] PRIYA = {2, 2};
  private static final byte[] NOBODY = {3, 3};
  private static final String ERROR = "java.io.IOException: down";
  private static final Duration RETRY = Duration.ofSeconds(1);

  protected abstract HoldStore store();

  /** Records a held event as handled and, if it was the key's last one, lifts the hold. */
  protected abstract void finish(GroupPartition partition, long position);

  /** The operator's half of the same store. */
  protected abstract OperatorStore operators();

  /** The held event at a position, or empty if there is none or it is no longer held. */
  protected abstract Optional<HeldEvent> heldEvent(GroupPartition partition, long position);

  /**
   * The time between creating a hold and its first retry, by the store's clock. It is compared
   * exactly, so read both times as one transaction wrote them.
   */
  protected abstract Duration firstRetry(GroupPartition partition, byte[] keyHash);

  @Test
  void g5EachTakeoverRaisesTheEpochOfItsPartition() {
    long first = store().raiseEpoch(PARTITION);
    long second = store().raiseEpoch(PARTITION);

    assertTrue(second > first);
    assertHolds(takeOver(PARTITION, 0));
    assertEquals(Set.of(), takeOver(PARTITION, 0).storedPositions());
  }

  @Test
  void g1EventsAreStoredUnchanged() {
    var headers =
        List.of(
            new Header("b", new byte[] {1}), new Header("a", null), new Header("b", new byte[0]));
    long epoch = store().raiseEpoch(PARTITION);

    store().hold(PARTITION, epoch, SAM, full(5, headers), ERROR, RETRY);
    store().append(PARTITION, epoch, SAM, full(6, headers));
    store()
        .hold(
            PARTITION,
            epoch,
            PRIYA,
            new RawEvent(7, 0, "CreateTime", null, null, null, List.of()),
            ERROR,
            RETRY);

    for (long position : new long[] {5, 6}) {
      var held = heldEvent(PARTITION, position).orElseThrow();
      assertArrayEquals(SAM, held.keyHash());
      assertEquals(position, held.event().position());
      assertEquals(1234, held.event().timestamp());
      assertEquals("LogAppendTime", held.event().timestampType());
      assertEquals(3, held.event().leaderEpoch());
      assertArrayEquals(new byte[] {0, -1}, held.event().key());
      assertArrayEquals(new byte[] {7}, held.event().value());
      assertEquals(
          List.of("b[1]", "anull", "b[]"),
          held.event().headers().stream()
              .map(header -> header.name() + Arrays.toString(header.value()))
              .toList());
    }
    var empty = heldEvent(PARTITION, 7).orElseThrow().event();
    assertArrayEquals(null, empty.key());
    assertArrayEquals(null, empty.value());
    assertEquals(null, empty.leaderEpoch());
  }

  @Test
  void g4LaterEventIsStoredBehindTheHold() {
    long epoch = store().raiseEpoch(PARTITION);
    store().hold(PARTITION, epoch, SAM, event(1), ERROR, RETRY);

    assertTrue(store().append(PARTITION, epoch, SAM, event(2)));

    assertEquals(1, heldEvent(PARTITION, 1).orElseThrow().attempts());
    assertEquals(0, heldEvent(PARTITION, 2).orElseThrow().attempts());
    assertEquals(ERROR, heldEvent(PARTITION, 1).orElseThrow().error());
    assertEquals(null, heldEvent(PARTITION, 2).orElseThrow().error());
    assertEquals(RETRY, firstRetry(PARTITION, SAM));
  }

  @Test
  void g4NothingIsAppendedWithoutAHold() {
    long epoch = store().raiseEpoch(PARTITION);
    store().hold(PARTITION, epoch, SAM, event(1), ERROR, RETRY);

    assertFalse(store().append(PARTITION, epoch, PRIYA, event(2)));
    finish(PARTITION, 1);
    assertFalse(store().append(PARTITION, epoch, SAM, event(3)));

    assertStored(1L);
  }

  @Test
  void g1AnotherFailureJoinsTheExistingHold() {
    long epoch = store().raiseEpoch(PARTITION);
    store().hold(PARTITION, epoch, SAM, event(1), ERROR, RETRY);
    store().hold(PARTITION, epoch, SAM, event(2), ERROR, Duration.ofSeconds(9));
    store().hold(PARTITION, epoch, PRIYA, event(3), ERROR, Duration.ofSeconds(9));

    assertEquals(1, heldEvent(PARTITION, 2).orElseThrow().attempts());
    assertEquals(RETRY, firstRetry(PARTITION, SAM));
    assertEquals(Duration.ofSeconds(9), firstRetry(PARTITION, PRIYA));
  }

  @Test
  void g5StoringAnEventAgainChangesNothing() {
    long epoch = store().raiseEpoch(PARTITION);
    store().hold(PARTITION, epoch, SAM, event(1), ERROR, RETRY);

    store().hold(PARTITION, epoch, SAM, event(1), "other", Duration.ofSeconds(9));
    assertTrue(store().append(PARTITION, epoch, SAM, event(1)));

    assertEquals(1, heldEvent(PARTITION, 1).orElseThrow().attempts());
    assertEquals(ERROR, heldEvent(PARTITION, 1).orElseThrow().error());
    assertEquals(RETRY, firstRetry(PARTITION, SAM));
  }

  @Test
  void g4FinishedEventNeverCreatesAHold() {
    long epoch = store().raiseEpoch(PARTITION);
    store().hold(PARTITION, epoch, SAM, event(1), ERROR, RETRY);
    finish(PARTITION, 1);

    store().hold(PARTITION, epoch, SAM, event(1), ERROR, RETRY);
    assertTrue(store().append(PARTITION, epoch, SAM, event(1)));

    assertHolds(takeOver(PARTITION, 0));
    assertEquals(Optional.empty(), heldEvent(PARTITION, 1));
  }

  @Test
  void g5OldEpochStoresNothing() {
    long old = store().raiseEpoch(PARTITION);
    store().hold(PARTITION, old, SAM, event(1), ERROR, RETRY);
    store().raiseEpoch(PARTITION);

    assertLost(() -> store().takeOver(PARTITION, old, 0));
    assertLost(() -> store().endReplay(PARTITION, old));
    assertLost(() -> store().append(PARTITION, old, SAM, event(1)));
    assertLost(() -> store().append(PARTITION, old, SAM, event(2)));
    assertLost(() -> store().append(PARTITION, old, PRIYA, event(2)));
    assertLost(() -> store().hold(PARTITION, old, SAM, event(1), ERROR, RETRY));
    assertLost(() -> store().hold(PARTITION, old, PRIYA, event(2), ERROR, RETRY));

    assertHolds(takeOver(PARTITION, 0), SAM);
    assertStored(1L);
  }

  @Test
  void g5TakeoverLoadsEveryHoldAndThePositionsFromTheProgress() {
    long epoch = store().raiseEpoch(PARTITION);
    store().hold(PARTITION, epoch, SAM, event(1), ERROR, RETRY);
    store().append(PARTITION, epoch, SAM, event(2));
    store().hold(PARTITION, epoch, PRIYA, event(3), ERROR, RETRY);
    finish(PARTITION, 3);

    var takeover = takeOver(PARTITION, 3);

    assertHolds(takeover, SAM);
    assertEquals(Set.of(3L), takeover.storedPositions());
  }

  @Test
  void g5ReplayForgetsOnlyTheHandledEventsFromTheProgressOn() {
    long epoch = store().raiseEpoch(PARTITION);
    for (long position = 1; position <= 6; position++) {
      store().hold(PARTITION, epoch, SAM, event(position), ERROR, RETRY);
    }
    finish(PARTITION, 1);
    finish(PARTITION, 2);
    operators().skip(PARTITION, SAM, 3, "Ada", "bad data");
    finish(PARTITION, 4);
    finish(PARTITION, 6);

    var takeover = takeOver(PARTITION, 2);

    assertEquals(6, takeover.replayUntil());
    assertEquals(Set.of(3L, 5L), takeover.storedPositions());
    assertEquals(1, takeover.heldEvents());
    assertHolds(takeover, SAM);
    assertStored(1L, 3L, 5L);
    assertTrue(heldEvent(PARTITION, 5).isPresent());
  }

  @Test
  void g5EventStoredExactlyAtTheProgressIsNoReplay() {
    long epoch = store().raiseEpoch(PARTITION);
    store().hold(PARTITION, epoch, SAM, event(5), ERROR, RETRY);
    finish(PARTITION, 5);

    assertNull(takeOver(PARTITION, 5).replayUntil());
    assertStored(5L);
    assertEquals(5, takeOver(PARTITION, 4).replayUntil());
    assertStored();
  }

  @Test
  void g5ReplayGoesOnUntilTheProgressIsPastItsEnd() {
    long epoch = store().raiseEpoch(PARTITION);
    store().hold(PARTITION, epoch, SAM, event(5), ERROR, RETRY);
    finish(PARTITION, 5);

    assertEquals(5, takeOver(PARTITION, 2).replayUntil());
    assertEquals(5, takeOver(PARTITION, 4).replayUntil());
    assertEquals(5, takeOver(PARTITION, 5).replayUntil());
    assertNull(takeOver(PARTITION, 6).replayUntil());
    assertNull(takeOver(PARTITION, 5).replayUntil());
  }

  /** Tells a replay that starts from one that goes on, and shows when a takeover ends one. */
  @Test
  void g5TakeoverTellsWhichReplayWasGoingOnBefore() {
    long epoch = store().raiseEpoch(PARTITION);
    store().hold(PARTITION, epoch, SAM, event(5), ERROR, RETRY);

    assertNull(takeOver(PARTITION, 5).previousReplayUntil());
    assertNull(takeOver(PARTITION, 2).previousReplayUntil());
    assertEquals(5, takeOver(PARTITION, 2).previousReplayUntil());
    assertEquals(5, takeOver(PARTITION, 6).previousReplayUntil());
    assertNull(takeOver(PARTITION, 6).previousReplayUntil());
  }

  @Test
  void g5ReplayThatEndedStaysEnded() {
    long epoch = store().raiseEpoch(PARTITION);
    store().hold(PARTITION, epoch, SAM, event(5), ERROR, RETRY);
    epoch = store().raiseEpoch(PARTITION);
    assertEquals(5, store().takeOver(PARTITION, epoch, 2).replayUntil());

    store().endReplay(PARTITION, epoch);
    store().endReplay(PARTITION, epoch);

    var takeover = takeOver(PARTITION, 5);
    assertNull(takeover.replayUntil());
    assertNull(takeover.previousReplayUntil());
  }

  @Test
  void g1StoringNeverDeletesASkippedEvent() {
    long epoch = store().raiseEpoch(PARTITION);
    store().hold(PARTITION, epoch, SAM, event(1), ERROR, RETRY);
    operators().skip(PARTITION, SAM, 1, "Ada", "bad data");

    store().hold(PARTITION, epoch, SAM, event(2), ERROR, RETRY);

    assertStored(1L, 2L);
  }

  @Test
  void g1OnlyHeldEventsOfThePartitionAreCounted() {
    long epoch = store().raiseEpoch(PARTITION);
    assertCount(0, false, epoch, SAM, 1);
    store().hold(PARTITION, epoch, SAM, event(1), ERROR, RETRY);
    store().append(PARTITION, epoch, SAM, event(2));
    store().hold(PARTITION, epoch, PRIYA, event(3), ERROR, null);
    var other = new GroupPartition("payments", "transfers", 1);
    store().hold(other, store().raiseEpoch(other), SAM, event(4), ERROR, RETRY);

    assertCount(3, true, epoch, SAM, 4);
    assertCount(3, false, epoch, SAM, 2);
    finish(PARTITION, 1);
    assertCount(2, true, epoch, SAM, 4);
    finish(PARTITION, 2);
    assertCount(1, false, epoch, SAM, 4);

    assertEquals(1, takeOver(PARTITION, 3).heldEvents());
    assertEquals(1, takeOver(PARTITION, 9).heldEvents());
    assertLost(() -> store().count(PARTITION, epoch, SAM, event(4)));
  }

  @Test
  void g1StoringDeletesOnlyFinishedEventsBeforeIt() {
    long epoch = store().raiseEpoch(PARTITION);
    for (long position : new long[] {1, 2, 3, 6}) {
      store().hold(PARTITION, epoch, SAM, event(position), ERROR, RETRY);
    }
    finish(PARTITION, 1);
    finish(PARTITION, 6);

    store().append(PARTITION, epoch, SAM, event(4));
    assertStored(2L, 3L, 4L, 6L);

    finish(PARTITION, 2);
    long next = store().raiseEpoch(PARTITION);
    store().hold(PARTITION, next, PRIYA, event(5), ERROR, RETRY);
    assertStored(3L, 4L, 5L, 6L);
  }

  @Test
  void g1HoldsAreFiledUnderGroupTopicAndPartition() {
    long epoch = store().raiseEpoch(PARTITION);
    store().hold(PARTITION, epoch, SAM, event(1), ERROR, RETRY);
    store().hold(PARTITION, epoch, SAM, event(2), ERROR, RETRY);
    finish(PARTITION, 1);

    for (var other :
        List.of(
            new GroupPartition("other", "transfers", 0),
            new GroupPartition("payments", "other", 0),
            new GroupPartition("payments", "transfers", 1))) {
      long otherEpoch = store().raiseEpoch(other);
      var takeover = store().takeOver(other, otherEpoch, 0);
      assertHolds(takeover);
      assertEquals(Set.of(), takeover.storedPositions());
      assertNull(takeover.replayUntil());
      assertFalse(store().append(other, otherEpoch, SAM, event(2)));
      store().hold(other, otherEpoch, SAM, event(2), ERROR, RETRY);
      assertTrue(heldEvent(other, 2).isPresent());
    }
    assertTrue(store().append(PARTITION, epoch, SAM, event(2)));
    assertStored(1L, 2L);
  }

  private void assertCount(
      int heldEvents, boolean wouldAppend, long epoch, byte[] keyHash, long position) {
    assertEquals(
        new HoldStore.Count(heldEvents, wouldAppend),
        store().count(PARTITION, epoch, keyHash, event(position)));
  }

  private static void assertLost(Executable call) {
    assertThrows(PartitionLostException.class, call);
  }

  /** An event that isn't stored, of a key that isn't on hold, is not appended. */
  private void assertStored(Long... positions) {
    long epoch = store().raiseEpoch(PARTITION);
    assertEquals(
        Set.of(positions),
        LongStream.range(0, 10)
            .filter(position -> store().append(PARTITION, epoch, NOBODY, event(position)))
            .boxed()
            .collect(toSet()));
  }

  private HoldStore.Takeover takeOver(GroupPartition partition, long savedProgress) {
    return store().takeOver(partition, store().raiseEpoch(partition), savedProgress);
  }

  private static void assertHolds(HoldStore.Takeover takeover, byte[]... keyHashes) {
    var hex = HexFormat.of();
    assertEquals(
        Arrays.stream(keyHashes).map(hex::formatHex).sorted().toList(),
        takeover.heldKeys().stream().map(hex::formatHex).sorted().toList());
  }

  private static RawEvent full(long position, List<Header> headers) {
    return new RawEvent(
        position, 1234, "LogAppendTime", 3, new byte[] {0, -1}, new byte[] {7}, headers);
  }

  private static RawEvent event(long position) {
    return new RawEvent(position, 0, "CreateTime", null, new byte[] {9}, new byte[] {9}, List.of());
  }
}
