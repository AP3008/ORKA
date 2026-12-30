package io.github.ap3008.orka.core.testing;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.LeaseStore;
import io.github.ap3008.orka.core.internal.LeaseStore.Lease;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.core.internal.RawEvent.Header;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * What a worker needs from every {@link LeaseStore}. Extend it and supply both halves of one store,
 * which must be empty for each test.
 *
 * <p>No test waits or moves a clock: what must be over takes {@link #NOW}, and what must not be
 * over takes {@link #LATER}. The store's clock must move between two transactions.
 */
public abstract class LeaseStoreContract {

  private static final Duration NOW = Duration.ZERO;
  private static final Duration LATER = Duration.ofHours(1);
  private static final GroupPartition PARTITION = new GroupPartition("payments", "transfers", 0);
  private static final byte[] SAM = {1, 1};
  private static final byte[] PRIYA = {2, 2};
  private static final String ERROR = "java.io.IOException: down";

  private long epoch;

  protected abstract HoldStore holds();

  protected abstract LeaseStore leases();

  /** The held event at a position, or empty if there is none or it is no longer held. */
  protected abstract Optional<HeldEvent> heldEvent(GroupPartition partition, long position);

  /**
   * Whether an event is still stored at a position, but without its key, key hash, value, headers,
   * timestamp and its type, leader epoch and error text.
   */
  protected abstract boolean isWiped(GroupPartition partition, long position);

  /** Whether a key is on hold and needs attention. */
  protected abstract boolean needsAttention(GroupPartition partition, byte[] keyHash);

  @BeforeEach
  void takeOver() {
    epoch = holds().raiseEpoch(PARTITION);
  }

  @ParameterizedTest
  @CsvSource({"LogAppendTime, 0", "NoTimestampType,"})
  void g2ClaimReturnsTheOldestHeldEventUnchanged(String timestampType, Integer leaderEpoch) {
    var event =
        new RawEvent(
            5,
            1234,
            timestampType,
            leaderEpoch,
            new byte[] {0, -1},
            new byte[] {7},
            List.of(new Header("b", new byte[] {1}), new Header("a", null)));
    hold(SAM, 6, NOW);
    holds().hold(PARTITION, epoch, SAM, event, ERROR, NOW);

    var lease = claim(LATER);

    assertEquals(PARTITION, lease.partition());
    assertArrayEquals(SAM, lease.keyHash());
    assertEquals(5, lease.event().position());
    assertEquals(1234, lease.event().timestamp());
    assertEquals(timestampType, lease.event().timestampType());
    assertEquals(leaderEpoch, lease.event().leaderEpoch());
    assertArrayEquals(new byte[] {0, -1}, lease.event().key());
    assertArrayEquals(new byte[] {7}, lease.event().value());
    assertEquals(List.of("b", "a"), lease.event().headers().stream().map(Header::name).toList());
    assertArrayEquals(new byte[] {1}, lease.event().headers().get(0).value());
    assertNull(lease.event().headers().get(1).value());
  }

  @Test
  void g2KeyIsClaimedAgainOnlyAfterItsLeaseExpired() {
    hold(SAM, 1, NOW);
    var expired = claim(NOW);

    var live = claim(LATER);

    assertNotEquals(expired.token(), live.token());
    assertEquals(1, live.event().position());
    assertNoneDue();
  }

  @Test
  void g3KeyThatIsNotDueIsNotClaimed() {
    hold(SAM, 1, LATER);
    hold(PRIYA, 2, NOW);

    assertEquals(2, claim(LATER).event().position());
    assertNoneDue();
  }

  @Test
  void g3KeyThatHasBeenDueLongestIsClaimedFirst() {
    hold(PRIYA, 1, NOW);
    hold(SAM, 2, NOW);
    var priya = claim(LATER);
    assertEquals(1, priya.event().position());
    leases().failed(priya, ERROR, NOW);

    assertEquals(2, claim(LATER).event().position());
    assertEquals(1, claim(LATER).event().position());
  }

  @Test
  void g4ClaimCoversEveryPartitionOfOneGroupAndTopic() {
    var other = new GroupPartition("payments", "transfers", 1);
    holds().hold(other, holds().raiseEpoch(other), SAM, event(1), ERROR, NOW);

    assertNull(leases().claim("other", "transfers", LATER));
    assertNull(leases().claim("payments", "other", LATER));
    assertEquals(other, claim(LATER).partition());
  }

  @Test
  void g2SuccessWipesTheEventAndGoesOnWithTheNextUnderTheSameLease() {
    hold(SAM, 1, NOW);
    assertTrue(append(SAM, 3));
    assertTrue(append(SAM, 2));
    var first = claim(LATER);

    var second = leases().succeeded(first, LATER);

    assertNotNull(second);
    assertEquals(first.token(), second.token());
    assertEquals(2, second.event().position());
    assertTrue(isWiped(PARTITION, 1));
    assertFalse(isWiped(PARTITION, 2));
    assertNoneDue();
  }

  @Test
  void g4HoldIsLiftedOnlyWhenNoHeldEventIsLeft() {
    hold(SAM, 1, NOW);
    hold(PRIYA, 2, NOW);
    var first = claim(LATER);
    assertTrue(append(SAM, 3));

    var last = leases().succeeded(first, LATER);
    assertNotNull(last);
    assertEquals(3, last.event().position());
    assertTrue(append(SAM, 4));
    last = leases().succeeded(last, LATER);
    assertNotNull(last);

    assertNull(leases().succeeded(last, LATER));
    assertFalse(append(SAM, 5));
    assertTrue(append(PRIYA, 5));
  }

  @Test
  void g5RepeatedSuccessLeavesTheNextEventHeld() {
    hold(SAM, 1, NOW);
    append(SAM, 2);
    var first = claim(LATER);
    leases().succeeded(first, LATER);

    assertGoesOnWithEvent2(leases().succeeded(first, LATER));
    append(SAM, 3);
    assertFalse(isWiped(PARTITION, 1));
    assertGoesOnWithEvent2(leases().succeeded(first, LATER));
  }

  @Test
  void g5RepeatedSuccessLeavesALaterHoldAlone() {
    hold(SAM, 1, NOW);
    var lease = claim(LATER);
    leases().succeeded(lease, LATER);
    hold(SAM, 2, NOW);

    assertNull(leases().succeeded(lease, LATER));

    assertTrue(heldEvent(PARTITION, 2).isPresent());
    assertEquals(2, claim(LATER).event().position());
  }

  @Test
  void g3LeaseThatIsNotKeptLeavesTheKeyDueAtOnce() {
    hold(SAM, 1, NOW);
    append(SAM, 2);
    var lease = claim(LATER);
    hold(PRIYA, 3, NOW);

    assertNull(leases().succeeded(lease, null));
    assertNull(leases().succeeded(lease, null));
    leases().renew(lease, LATER);

    assertTrue(isWiped(PARTITION, 1));
    assertEquals(3, claim(LATER).event().position());
    assertEquals(2, claim(LATER).event().position());
  }

  @Test
  void g4LeaseThatIsNotKeptStillLiftsAnEmptyHold() {
    hold(SAM, 1, NOW);

    assertNull(leases().succeeded(claim(LATER), null));

    assertFalse(append(SAM, 2));
  }

  @Test
  void g1FailureIsCountedOnceAndGivesUpTheLease() {
    hold(SAM, 1, NOW);
    append(SAM, 2);
    var lease = claim(LATER);

    leases().failed(lease, "first", NOW);
    leases().failed(lease, "repeated", LATER);
    leases().renew(lease, LATER);

    assertEquals(2, heldEvent(PARTITION, 1).orElseThrow().attempts());
    assertEquals("first", heldEvent(PARTITION, 1).orElseThrow().error());
    assertEquals(0, heldEvent(PARTITION, 2).orElseThrow().attempts());
    var again = claim(LATER);
    assertEquals(1, again.event().position());
    leases().failed(again, "second", LATER);
    assertEquals(3, heldEvent(PARTITION, 1).orElseThrow().attempts());
    assertNoneDue();
  }

  @Test
  void g1LeaseCountsTheFailuresOfItsOwnEvent() {
    hold(SAM, 1, NOW);
    append(SAM, 2);
    var first = claim(LATER);
    assertEquals(1, first.attempts());
    leases().failed(first, ERROR, NOW);

    var again = claim(LATER);
    assertEquals(2, again.attempts());
    var next = leases().succeeded(again, LATER);
    assertNotNull(next);
    assertEquals(0, next.attempts());
    leases().failed(next, ERROR, NOW);
    assertEquals(1, claim(LATER).attempts());
  }

  @Test
  void g1HoldThatNeedsAttentionIsNeverClaimedAndKeepsLaterEvents() {
    hold(SAM, 1, null);
    hold(PRIYA, 2, NOW);

    assertTrue(needsAttention(PARTITION, SAM));
    assertFalse(needsAttention(PARTITION, PRIYA));
    assertTrue(append(SAM, 3));
    assertEquals(2, claim(LATER).event().position());
    assertNoneDue();
    assertEquals(1, heldEvent(PARTITION, 1).orElseThrow().attempts());
    assertTrue(heldEvent(PARTITION, 3).isPresent());
    assertEquals(2, holds().takeOver(PARTITION, epoch, 1).heldKeys().size());
  }

  @Test
  void g1RepeatedHoldNeitherSetsNorClearsNeedsAttention() {
    hold(SAM, 1, null);
    hold(SAM, 1, NOW);
    hold(SAM, 2, NOW);
    hold(PRIYA, 3, NOW);
    hold(PRIYA, 3, null);
    hold(PRIYA, 4, null);

    assertTrue(needsAttention(PARTITION, SAM));
    assertFalse(needsAttention(PARTITION, PRIYA));
    assertEquals(1, heldEvent(PARTITION, 1).orElseThrow().attempts());
    assertEquals(3, claim(LATER).event().position());
    assertNoneDue();
  }

  @Test
  void g1FailureCanMakeTheKeyNeedAttention() {
    hold(SAM, 1, NOW);
    var lease = claim(LATER);

    leases().failed(lease, "last", null);
    leases().failed(lease, "repeated", null);
    leases().failed(lease, "repeated", NOW);
    leases().renew(lease, NOW);

    assertTrue(needsAttention(PARTITION, SAM));
    assertEquals(2, heldEvent(PARTITION, 1).orElseThrow().attempts());
    assertEquals("last", heldEvent(PARTITION, 1).orElseThrow().error());
    assertNoneDue();
    assertTrue(append(SAM, 2));
    assertNoneDue();
  }

  @Test
  void g5LostLeaseChangesNothing() {
    hold(SAM, 1, NOW);
    append(SAM, 2);
    var lost = claim(NOW);
    var current = claim(NOW);

    assertNull(leases().succeeded(lost, LATER));
    assertNull(leases().succeeded(lost, null));
    leases().failed(lost, "late", LATER);
    leases().failed(lost, "late", null);
    leases().renew(lost, LATER);

    var held = heldEvent(PARTITION, 1).orElseThrow();
    assertEquals(1, held.attempts());
    assertEquals(ERROR, held.error());
    assertFalse(needsAttention(PARTITION, SAM));
    assertGoesOnWithEvent2(leases().succeeded(current, NOW));
    assertEquals(2, claim(LATER).event().position());
  }

  @Test
  void g2RenewedLeaseIsLiveAgain() {
    hold(SAM, 1, NOW);
    var lease = claim(NOW);

    leases().renew(lease, LATER);
    assertNoneDue();

    leases().renew(lease, NOW);
    assertEquals(1, claim(LATER).event().position());
  }

  @Test
  void g5ExpiredLeaseThatNobodyClaimedStillRecords() {
    hold(SAM, 1, NOW);

    assertNull(leases().succeeded(claim(NOW), LATER));

    assertTrue(isWiped(PARTITION, 1));
    assertNoneDue();
  }

  @Test
  void g2NextEventStartsUnderALiveLease() {
    hold(SAM, 1, NOW);
    append(SAM, 2);

    assertGoesOnWithEvent2(leases().succeeded(claim(NOW), LATER));

    assertNoneDue();
  }

  @Test
  void g5KeyOfAReplayingPartitionIsNotClaimedAndHidesNoOther() {
    var other = new GroupPartition("payments", "transfers", 1);
    hold(SAM, 1, NOW);
    append(SAM, 2);
    hold(PRIYA, 3, null);
    holds().hold(other, holds().raiseEpoch(other), SAM, event(1), ERROR, NOW);
    takeOverFrom(1);

    assertEquals(other, claim(LATER).partition());
    assertNoneDue();
    append(SAM, 0);
    assertNoneDue();

    holds().endReplay(PARTITION, epoch);
    assertEquals(0, claim(LATER).event().position());
    assertNoneDue();
    assertTrue(needsAttention(PARTITION, PRIYA));
  }

  @Test
  void g5ReplayTakesEveryLeaseAwayForGood() {
    hold(SAM, 1, NOW);
    append(SAM, 2);
    hold(PRIYA, 3, NOW);
    var sam = claim(LATER);
    var priya = claim(LATER);
    takeOverFrom(1);

    assertNull(leases().succeeded(sam, LATER));
    holds().endReplay(PARTITION, epoch);
    assertNull(leases().succeeded(sam, LATER));
    leases().renew(sam, LATER);
    leases().failed(priya, "late", null);

    assertEquals(1, heldEvent(PARTITION, 3).orElseThrow().attempts());
    assertEquals(ERROR, heldEvent(PARTITION, 3).orElseThrow().error());
    assertEquals(1, claim(LATER).event().position());
    assertEquals(3, claim(LATER).event().position());
  }

  @Test
  void g2OrdinaryTakeoverLeavesTheLeasesAlone() {
    hold(SAM, 1, NOW);
    var lease = claim(LATER);
    takeOverFrom(1);

    assertNoneDue();
    leases().succeeded(lease, LATER);
    assertTrue(isWiped(PARTITION, 1));
  }

  private void takeOverFrom(long savedProgress) {
    epoch = holds().raiseEpoch(PARTITION);
    holds().takeOver(PARTITION, epoch, savedProgress);
  }

  private void assertGoesOnWithEvent2(Lease lease) {
    assertNotNull(lease);
    assertEquals(2, lease.event().position());
    assertTrue(heldEvent(PARTITION, 2).isPresent());
  }

  private void assertNoneDue() {
    assertNull(leases().claim("payments", "transfers", LATER));
  }

  private Lease claim(Duration length) {
    var lease = leases().claim("payments", "transfers", length);
    assertNotNull(lease);
    return lease;
  }

  private void hold(byte[] keyHash, long position, Duration firstRetry) {
    holds().hold(PARTITION, epoch, keyHash, event(position), ERROR, firstRetry);
  }

  private boolean append(byte[] keyHash, long position) {
    return holds().append(PARTITION, epoch, keyHash, event(position));
  }

  private static RawEvent event(long position) {
    return new RawEvent(position, 0, "CreateTime", 3, new byte[] {9}, new byte[] {9}, List.of());
  }
}
