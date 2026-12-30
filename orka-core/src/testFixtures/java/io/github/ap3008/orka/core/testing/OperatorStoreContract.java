package io.github.ap3008.orka.core.testing;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.LeaseStore;
import io.github.ap3008.orka.core.internal.LeaseStore.Lease;
import io.github.ap3008.orka.core.internal.OperatorStore;
import io.github.ap3008.orka.core.internal.OperatorStore.HeldKey;
import io.github.ap3008.orka.core.internal.OperatorStore.HoldCount;
import io.github.ap3008.orka.core.internal.OperatorStore.Retry;
import io.github.ap3008.orka.core.internal.OperatorStore.State;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.core.internal.RetrySettings;
import io.github.ap3008.orka.core.internal.SkipRefusedException;
import io.github.ap3008.orka.core.internal.SkipRefusedException.Refusal;
import io.github.ap3008.orka.core.internal.Timing;
import io.github.ap3008.orka.core.internal.Worker;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * What an operator needs from every {@link OperatorStore}. Extend it and supply all three roles of
 * one store, which must be empty for each test.
 *
 * <p>No test waits: what must be over takes {@link #NOW}, and what must not be over takes {@link
 * #LATER}. The store's clock must move between two transactions. Only the tests of the clean-up
 * move it further.
 */
public abstract class OperatorStoreContract {

  private static final Duration NOW = Duration.ZERO;
  private static final Duration LATER = Duration.ofHours(1);
  private static final GroupPartition PARTITION = new GroupPartition("payments", "transfers", 0);
  private static final byte[] SAM = {1, 1};
  private static final byte[] PRIYA = {2, 2};
  private static final byte[] NOOR = {(byte) 0xff};
  private static final String ERROR = "java.io.IOException: down";

  private static final Timing NEVER_WAITS =
      new Timing() {
        @Override
        public Runnable every(Duration interval, Runnable action) {
          return () -> {};
        }

        @Override
        public void sleep(Duration duration) {
          throw new AssertionError("The store failed");
        }
      };

  protected abstract HoldStore holds();

  protected abstract LeaseStore leases();

  protected abstract OperatorStore operators();

  /** The skipped event at a position, or empty if there is none. */
  protected abstract Optional<SkippedEvent> skippedEvent(GroupPartition partition, long position);

  /** Moves the store's clock forward. */
  protected abstract void pass(Duration time);

  @Test
  void g1ListShowsAWaitingKey() {
    long epoch = takeOver(PARTITION);
    holds().hold(PARTITION, epoch, SAM, event(5, SAM), ERROR, LATER);
    holds().append(PARTITION, epoch, SAM, event(7, SAM));
    holds().append(PARTITION, epoch, SAM, event(6, SAM));

    var sam = onlyKey();

    assertEquals(PARTITION, sam.partition());
    assertArrayEquals(SAM, sam.keyHash());
    assertArrayEquals(SAM, sam.key());
    assertEquals(State.WAITING, sam.state());
    assertEquals(3, sam.heldEvents());
    assertEquals(5, sam.oldestPosition());
    assertEquals(1, sam.attempts());
    assertEquals(sam.oldestHeldAt().plus(LATER), sam.nextAttempt());
    assertEquals(ERROR, sam.error());
    assertFalse(sam.running());
  }

  @Test
  void g1ListShowsAKeyThatNeedsAttention() {
    hold(PARTITION, SAM, 1, NOW);
    leases().failed(claim(LATER), "last", null);

    var sam = onlyKey();

    assertEquals(State.NEEDS_ATTENTION, sam.state());
    assertNull(sam.nextAttempt());
    assertEquals(2, sam.attempts());
    assertEquals("last", sam.error());
    assertFalse(sam.running());
  }

  @Test
  void g1ListShowsARunningKeyAndItsNextEvent() {
    long epoch = takeOver(PARTITION);
    holds().hold(PARTITION, epoch, SAM, event(1, SAM), ERROR, NOW);
    holds().append(PARTITION, epoch, SAM, event(2, SAM));
    var before = onlyKey();

    var next = leases().succeeded(claim(LATER), LATER);

    var sam = onlyKey();
    assertTrue(sam.running());
    assertEquals(State.WAITING, sam.state());
    assertEquals(1, sam.heldEvents());
    assertEquals(2, sam.oldestPosition());
    assertTrue(sam.oldestHeldAt().isAfter(before.oldestHeldAt()));
    assertEquals(0, sam.attempts());
    assertNull(sam.error());
    leases().renew(next, NOW);
    assertFalse(onlyKey().running());
  }

  @Test
  void g1ListShowsAnEventWithoutAKey() {
    hold(PARTITION, NOOR, 1, NOW, null);

    var alone = onlyKey();

    assertNull(alone.key());
    assertArrayEquals(NOOR, alone.keyHash());
    assertEquals(1, alone.heldEvents());
    assertEquals(1, alone.oldestPosition());
  }

  @Test
  void g1PagesHaveEveryKeyOnce() {
    for (int partition = 0; partition < 5; partition++) {
      var id = new GroupPartition("payments", "transfers", partition);
      for (int key = 0; key < 5; key++) {
        hold(id, new byte[] {(byte) (key * 60)}, key, NOW);
      }
    }

    var sizes = new ArrayList<Integer>();
    var seen = new ArrayList<Long>();
    HeldKey last = null;
    do {
      var page = operators().list("payments", "transfers", false, last, 10);
      sizes.add(page.size());
      page.forEach(key -> seen.add(key.partition().partition() * 10 + key.oldestPosition()));
      last = page.get(page.size() - 1);
    } while (sizes.get(sizes.size() - 1) == 10);

    assertEquals(List.of(10, 10, 5), sizes);
    assertEquals(25, seen.size());
    assertEquals(seen.stream().distinct().sorted().toList(), seen);
  }

  @Test
  void g1HoldsThatComeAndGoBetweenPagesMoveNoOtherKey() {
    hold(PARTITION, SAM, 1, NOW);
    hold(PARTITION, PRIYA, 2, LATER);
    hold(PARTITION, NOOR, 3, LATER);
    var sam = operators().list("payments", "transfers", false, null, 1).get(0);
    assertEquals(1, sam.oldestPosition());

    leases().succeeded(claim(LATER), LATER);
    hold(PARTITION, new byte[] {0}, 4, LATER);

    var rest = operators().list("payments", "transfers", false, sam, 10);
    assertEquals(List.of(2L, 3L), rest.stream().map(HeldKey::oldestPosition).toList());
  }

  @Test
  void g1ListCoversOneGroupAndTopicAndCanLeaveOutWaitingKeys() {
    hold(PARTITION, SAM, 1, LATER);
    hold(PARTITION, PRIYA, 2, null);
    hold(new GroupPartition("other", "transfers", 0), SAM, 3, null);
    hold(new GroupPartition("payments", "other", 0), SAM, 4, null);

    assertEquals(List.of(1L, 2L), listed("payments", "transfers", false));
    assertEquals(List.of(2L), listed("payments", "transfers", true));
    assertEquals(List.of(3L), listed("other", "transfers", false));
  }

  @Test
  void g4CountHoldsCountsTheKeysOfEveryGroupAndTopic() {
    assertEquals(List.of(), operators().countHolds());
    long epoch = takeOver(PARTITION);
    holds().hold(PARTITION, epoch, SAM, event(1, SAM), ERROR, NOW);
    holds().append(PARTITION, epoch, SAM, event(2, SAM));
    hold(new GroupPartition("payments", "transfers", 1), SAM, 3, null);
    hold(new GroupPartition("payments", "other", 0), SAM, 4, null);
    hold(new GroupPartition("other", "transfers", 0), SAM, 5, LATER);

    assertEquals(
        Set.of(
            new HoldCount("payments", "transfers", 2),
            new HoldCount("payments", "other", 1),
            new HoldCount("other", "transfers", 1)),
        Set.copyOf(operators().countHolds()));

    leases().succeeded(leases().claim("payments", "transfers", LATER), null);
    leases().succeeded(leases().claim("payments", "transfers", LATER), null);
    operators().skip(new GroupPartition("payments", "transfers", 1), SAM, 3, "Ada", "bad data");
    operators().skip(new GroupPartition("payments", "other", 0), SAM, 4, "Ada", "bad data");
    assertEquals(List.of(new HoldCount("other", "transfers", 1)), operators().countHolds());
  }

  @Test
  void g1KeyThatNeedsAttentionIsClaimedRightAfterARetryAndGets100Attempts() throws Exception {
    hold(PARTITION, SAM, 1, null);

    assertEquals(Retry.DUE, operators().retry(PARTITION, SAM));

    var sam = onlyKey();
    assertEquals(State.WAITING, sam.state());
    assertEquals(0, sam.attempts());
    assertEquals(ERROR, sam.error());
    var runs = new ArrayList<Long>();
    var worker =
        new Worker(
            leases(),
            "payments",
            "transfers",
            (partition, event) -> {
              runs.add(event.position());
              throw new IOException("down");
            },
            NEVER_WAITS,
            new RetrySettings(Duration.ofNanos(1), Duration.ofNanos(1), 100, 10_000));
    while (onlyKey().state() == State.WAITING) {
      assertTrue(worker.round());
    }
    assertEquals(100, runs.size());
    assertEquals(100, onlyKey().attempts());
    assertFalse(worker.round());
  }

  @Test
  void g1RetryMakesAWaitingKeyDueAndTouchesOnlyItsOldestEvent() {
    long epoch = takeOver(PARTITION);
    holds().hold(PARTITION, epoch, SAM, event(1, SAM), ERROR, LATER);
    holds().hold(PARTITION, epoch, SAM, event(2, SAM), ERROR, LATER);
    assertNull(leases().claim("payments", "transfers", LATER));

    assertEquals(Retry.DUE, operators().retry(PARTITION, SAM));

    var lease = claim(LATER);
    assertEquals(1, lease.event().position());
    assertEquals(0, lease.attempts());
    var next = leases().succeeded(lease, LATER);
    assertNotNull(next);
    assertEquals(2, next.event().position());
    assertEquals(1, next.attempts());
  }

  @Test
  void g3RetryNeverMovesADueKeyBack() {
    hold(PARTITION, SAM, 1, NOW);
    hold(PARTITION, PRIYA, 2, NOW);

    operators().retry(PARTITION, SAM);

    assertEquals(1, claim(LATER).event().position());
  }

  @Test
  void g2RetryLeavesALiveLeaseAlone() {
    hold(PARTITION, SAM, 1, NOW);
    var lease = claim(LATER);

    assertEquals(Retry.RUNNING, operators().retry(PARTITION, SAM));
    assertEquals(0, operators().retryAll("payments", "transfers"));

    assertTrue(onlyKey().running());
    assertEquals(1, onlyKey().attempts());
    assertNull(leases().claim("payments", "transfers", LATER));
    leases().failed(lease, "recorded", LATER);
    assertEquals(2, onlyKey().attempts());
    assertEquals("recorded", onlyKey().error());
  }

  @Test
  void g1LateAnswerUnderAnExpiredLeaseCannotUndoARetry() {
    for (var retry :
        List.<Runnable>of(
            () -> assertEquals(Retry.DUE, operators().retry(PARTITION, SAM)),
            () -> assertEquals(1, operators().retryAll("payments", "transfers")))) {
      hold(PARTITION, SAM, 1, NOW);
      var expired = claim(NOW);

      retry.run();
      leases().renew(expired, LATER);
      leases().failed(expired, "late", null);
      assertNull(leases().succeeded(expired, LATER));

      assertEquals(State.WAITING, onlyKey().state());
      assertFalse(onlyKey().running());
      assertEquals(ERROR, onlyKey().error());
      var lease = claim(NOW);
      assertEquals(1, lease.event().position());
      assertEquals(0, lease.attempts());
    }
  }

  @Test
  void g4RetryOfAKeyThatIsNotOnHoldChangesNothing() {
    hold(PARTITION, SAM, 1, NOW);
    leases().succeeded(claim(LATER), LATER);

    assertEquals(Retry.NOT_ON_HOLD, operators().retry(PARTITION, SAM));

    assertEquals(0, operators().retryAll("payments", "transfers"));
    assertEquals(List.of(), listed("payments", "transfers", false));
    assertFalse(holds().append(PARTITION, takeOver(PARTITION), SAM, event(2, SAM)));
  }

  @Test
  void g1RetryTouchesNoOtherKeyPartitionGroupOrTopic() {
    var others =
        List.of(
            new GroupPartition("payments", "transfers", 1),
            new GroupPartition("other", "transfers", 0),
            new GroupPartition("payments", "other", 0));
    hold(PARTITION, SAM, 1, null);
    hold(PARTITION, PRIYA, 2, null);
    others.forEach(other -> hold(other, SAM, 3, null));

    operators().retry(PARTITION, SAM);

    assertEquals(List.of(2L, 3L), listed("payments", "transfers", true));
    assertEquals(List.of(3L), listed("other", "transfers", true));
    assertEquals(List.of(3L), listed("payments", "other", true));
  }

  @Test
  void g1RetryAllMakes1000KeysDueAndTouchesNoOtherTopic() {
    var other = new GroupPartition("payments", "other", 0);
    hold(other, SAM, 1, null);
    long epoch = takeOver(PARTITION);
    for (int i = 0; i < 1_000; i++) {
      byte[] key = {(byte) (i >> 8), (byte) i};
      holds().hold(PARTITION, epoch, key, event(i, key), ERROR, i % 2 == 0 ? null : LATER);
    }

    assertEquals(1_000, operators().retryAll("payments", "transfers"));

    var claimed = new HashSet<Long>();
    for (int i = 0; i < 1_000; i++) {
      var lease = claim(LATER);
      assertEquals(0, lease.attempts());
      claimed.add(lease.event().position());
    }
    assertEquals(1_000, claimed.size());
    assertEquals(List.of(1L), listed("payments", "other", true));
  }

  @Test
  void g2SkippingTheFirstOfThreeEventsRunsTheOthersInOrder() throws Exception {
    holdThreeOfSam(LATER);

    operators().skip(PARTITION, SAM, 1, "Ada", "bad data");

    var second = onlyKey();
    assertEquals(State.WAITING, second.state());
    assertEquals(2, second.oldestPosition());
    assertEquals(2, second.heldEvents());
    var sam = List.of(samsEvent(1), samsEvent(2), samsEvent(3));
    var runs = new ArrayList<OrderChecker.Run>();
    runs.add(run(sam.get(0), 0, false));
    var skipped = Map.of(sam.get(0), Instant.ofEpochSecond(1));
    var worker =
        new Worker(
            leases(),
            "payments",
            "transfers",
            (partition, event) -> runs.add(run(samsEvent(event.position()), runs.size() + 1, true)),
            NEVER_WAITS,
            new RetrySettings(Duration.ofNanos(1), Duration.ofNanos(1), 100, 10_000));
    assertTrue(worker.round());
    assertFalse(worker.round());
    assertEquals(List.of(1L, 2L, 3L), runs.stream().map(run -> run.event().number()).toList());
    assertEquals(
        new OrderChecker.Report(List.of(), 0, 0), OrderChecker.check(sam, runs, skipped, Set.of()));
    assertEquals(List.of(), listed("payments", "transfers", false));
  }

  @Test
  void g1SkipRecordsWhoWhyAndWhenAndKeepsTheContents() {
    hold(PARTITION, SAM, 1, null);
    var heldAt = onlyKey().oldestHeldAt();

    operators().skip(PARTITION, SAM, 1, "Ada", "bad data");
    hold(PARTITION, SAM, 2, null);

    var skipped = skippedEvent(PARTITION, 1).orElseThrow();
    assertEquals("Ada", skipped.operator());
    assertEquals("bad data", skipped.reason());
    assertTrue(skipped.skippedAt().isAfter(heldAt));
    assertTrue(skipped.skippedAt().isBefore(onlyKey().oldestHeldAt()));
    assertContentsKept(skipped);
  }

  @Test
  void g1AfterASkipTheNextEventIsDueAtOnceWithNoAttempts() {
    long epoch = takeOver(PARTITION);
    holds().hold(PARTITION, epoch, SAM, event(1, SAM), ERROR, null);
    holds().hold(PARTITION, epoch, SAM, event(2, SAM), ERROR, null);

    operators().skip(PARTITION, SAM, 1, "Ada", "bad data");

    var lease = claim(LATER);
    assertEquals(2, lease.event().position());
    assertEquals(0, lease.attempts());
  }

  @Test
  void g2OnlyTheOldestHeldEventCanBeSkipped() {
    holdThreeOfSam(NOW);

    assertRefused(Refusal.NOT_OLDEST, 2);
    assertRefused(Refusal.NOT_OLDEST, 0);

    assertEquals(1, onlyKey().oldestPosition());
    assertEquals(3, onlyKey().heldEvents());
  }

  @Test
  void g1RepeatingASkipNeverSkipsTheNextEvent() {
    holdThreeOfSam(NOW);
    operators().skip(PARTITION, SAM, 1, "Ada", "bad data");

    assertRefused(Refusal.NOT_OLDEST, 1);
    assertEquals(2, onlyKey().heldEvents());

    operators().skip(PARTITION, SAM, 2, "Ada", "bad data");
    operators().skip(PARTITION, SAM, 3, "Ada", "bad data");
    assertRefused(Refusal.NOT_ON_HOLD, 3);
  }

  @Test
  void g2RunningEventIsNotSkipped() {
    holdThreeOfSam(NOW);
    var lease = claim(LATER);

    assertRefused(Refusal.RUNNING, 1);

    assertEquals(2, leases().succeeded(lease, LATER).event().position());
    assertEquals(Optional.empty(), skippedEvent(PARTITION, 1));
  }

  @Test
  void g2EventOfAReplayingPartitionIsNotSkipped() {
    holdThreeOfSam(NOW);
    long epoch = takeOver(PARTITION);
    assertEquals(3, holds().takeOver(PARTITION, epoch, 0).replayUntil());

    assertRefused(Refusal.REPLAYING, 1);

    holds().endReplay(PARTITION, epoch);
    operators().skip(PARTITION, SAM, 1, "Ada", "bad data");
    assertEquals(2, onlyKey().oldestPosition());
  }

  @Test
  void g1SkipNeedsANameAndAReason() {
    hold(PARTITION, SAM, 1, NOW);

    assertRefused(Refusal.BLANK_OPERATOR, 1, " ", "bad data");
    assertRefused(Refusal.BLANK_REASON, 1, "Ada", "\n");

    assertEquals(1, onlyKey().heldEvents());
  }

  @Test
  void g1EveryRefusalSaysSomethingElse() {
    var messages = new HashSet<String>();
    for (var refusal : Refusal.values()) {
      messages.add(new SkipRefusedException(refusal).getMessage());
    }

    assertEquals(Refusal.values().length, messages.size());
  }

  @Test
  void g4SkippingTheOnlyHeldEventLiftsTheHold() {
    long epoch = takeOver(PARTITION);
    holds().hold(PARTITION, epoch, SAM, event(1, SAM), ERROR, NOW);

    operators().skip(PARTITION, SAM, 1, "Ada", "bad data");

    assertEquals(List.of(), listed("payments", "transfers", false));
    assertNull(leases().claim("payments", "transfers", LATER));
    assertFalse(holds().append(PARTITION, epoch, SAM, event(2, SAM)));
  }

  @Test
  void g1LateAnswerUnderAnExpiredLeaseCannotUndoASkip() {
    holdThreeOfSam(NOW);
    var expired = claim(NOW);

    operators().skip(PARTITION, SAM, 1, "Ada", "bad data");
    leases().renew(expired, LATER);
    leases().failed(expired, "late", null);
    assertNull(leases().succeeded(expired, LATER));

    var next = onlyKey();
    assertEquals(State.WAITING, next.state());
    assertFalse(next.running());
    assertEquals(2, next.oldestPosition());
    assertContentsKept(skippedEvent(PARTITION, 1).orElseThrow());
  }

  @Test
  void g1SkipTouchesNoOtherKeyPartitionGroupOrTopic() {
    var others =
        List.of(
            new GroupPartition("payments", "transfers", 1),
            new GroupPartition("other", "transfers", 0),
            new GroupPartition("payments", "other", 0));
    hold(PARTITION, SAM, 1, null);
    hold(PARTITION, PRIYA, 2, null);
    others.forEach(other -> hold(other, SAM, 1, null));

    operators().skip(PARTITION, SAM, 1, "Ada", "bad data");

    assertEquals(List.of(2L, 1L), listed("payments", "transfers", true));
    assertEquals(List.of(1L), listed("other", "transfers", true));
    assertEquals(List.of(1L), listed("payments", "other", true));
    others.forEach(other -> assertEquals(Optional.empty(), skippedEvent(other, 1)));
  }

  @Test
  void contentsOfASkippedEventAreWipedAfter7DaysAndTheRecordStays() {
    var retention = Duration.ofDays(7);
    hold(PARTITION, SAM, 1, NOW);
    hold(PARTITION, PRIYA, 2, NOW);
    operators().skip(PARTITION, SAM, 1, "Ada", "bad data");
    var before = skippedEvent(PARTITION, 1).orElseThrow();

    pass(Duration.ofDays(6));
    operators().wipeSkipped(retention);
    assertContentsKept(skippedEvent(PARTITION, 1).orElseThrow());

    operators().skip(PARTITION, PRIYA, 2, "Ada", "bad data");
    pass(Duration.ofDays(1));
    operators().wipeSkipped(retention);
    operators().wipeSkipped(retention);
    assertEquals(
        new SkippedEvent(null, "Ada", "bad data", before.skippedAt()),
        skippedEvent(PARTITION, 1).orElseThrow());
    assertNotNull(skippedEvent(PARTITION, 2).orElseThrow().contents());
  }

  @Test
  void cleanUpWipesNoHeldEvent() {
    hold(PARTITION, SAM, 1, LATER);

    pass(Duration.ofDays(8));
    operators().wipeSkipped(Duration.ofDays(7));

    assertArrayEquals(SAM, claim(LATER).event().key());
  }

  @Test
  void g1WipedEventStaysSkippedInAReplay() {
    long epoch = takeOver(PARTITION);
    holds().hold(PARTITION, epoch, SAM, event(1, SAM), ERROR, NOW);
    operators().skip(PARTITION, SAM, 1, "Ada", "bad data");
    pass(Duration.ofDays(7));
    operators().wipeSkipped(Duration.ofDays(7));

    holds().hold(PARTITION, epoch, PRIYA, event(2, PRIYA), ERROR, NOW);

    var takeover = holds().takeOver(PARTITION, takeOver(PARTITION), 0);
    assertEquals(Set.of(1L, 2L), takeover.storedPositions());
  }

  @Test
  void retentionMustBeMoreThan0() {
    for (var retention : List.of(Duration.ZERO, Duration.ofNanos(-1))) {
      assertThrows(IllegalArgumentException.class, () -> operators().wipeSkipped(retention));
    }
  }

  private void holdThreeOfSam(Duration firstRetry) {
    long epoch = takeOver(PARTITION);
    holds().hold(PARTITION, epoch, SAM, event(1, SAM), ERROR, firstRetry);
    holds().append(PARTITION, epoch, SAM, event(2, SAM));
    holds().append(PARTITION, epoch, SAM, event(3, SAM));
  }

  private void assertRefused(Refusal refusal, long position) {
    assertRefused(refusal, position, "Ada", "bad data");
  }

  private void assertRefused(Refusal refusal, long position, String operator, String reason) {
    var refused =
        assertThrows(
            SkipRefusedException.class,
            () -> operators().skip(PARTITION, SAM, position, operator, reason));
    assertEquals(refusal, refused.refusal());
  }

  /** The event must be one that {@link #hold} stored for Sam. */
  private static void assertContentsKept(SkippedEvent skipped) {
    assertArrayEquals(SAM, skipped.contents().keyHash());
    assertArrayEquals(SAM, skipped.contents().event().key());
    assertArrayEquals(new byte[] {9}, skipped.contents().event().value());
    assertEquals(1234, skipped.contents().event().timestamp());
    assertEquals("LogAppendTime", skipped.contents().event().timestampType());
    assertEquals(3, skipped.contents().event().leaderEpoch());
    assertEquals(ERROR, skipped.contents().error());
  }

  private static OrderChecker.Event samsEvent(long position) {
    return new OrderChecker.Event("sam", position);
  }

  /** One run, in the given second. */
  private static OrderChecker.Run run(OrderChecker.Event event, int second, boolean succeeded) {
    var time = Instant.ofEpochSecond(second);
    return new OrderChecker.Run(event, time, time, succeeded, false);
  }

  private List<Long> listed(String group, String topic, boolean onlyNeedsAttention) {
    return operators().list(group, topic, onlyNeedsAttention, null, 10).stream()
        .map(HeldKey::oldestPosition)
        .toList();
  }

  private HeldKey onlyKey() {
    var keys = operators().list("payments", "transfers", false, null, 10);
    assertEquals(1, keys.size());
    return keys.get(0);
  }

  private Lease claim(Duration length) {
    var lease = leases().claim("payments", "transfers", length);
    assertNotNull(lease);
    return lease;
  }

  private long takeOver(GroupPartition partition) {
    return holds().raiseEpoch(partition);
  }

  private void hold(GroupPartition partition, byte[] keyHash, long position, Duration firstRetry) {
    hold(partition, keyHash, position, firstRetry, keyHash);
  }

  private void hold(
      GroupPartition partition, byte[] keyHash, long position, Duration firstRetry, byte[] key) {
    holds().hold(partition, takeOver(partition), keyHash, event(position, key), ERROR, firstRetry);
  }

  private static RawEvent event(long position, byte[] key) {
    return new RawEvent(position, 1234, "LogAppendTime", 3, key, new byte[] {9}, List.of());
  }
}
