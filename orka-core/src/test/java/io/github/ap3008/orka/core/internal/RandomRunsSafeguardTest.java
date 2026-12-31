package io.github.ap3008.orka.core.internal;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.core.testing.InMemoryHoldStore;
import io.github.ap3008.orka.core.testing.RandomRun;
import io.github.ap3008.orka.core.testing.RandomRun.Result;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/** Shows that random runs catch a version without one of the safeguards in ADR 0008. */
class RandomRunsSafeguardTest {

  @Test
  void g4LiftingWithoutTheLockStrandsAnEvent() {
    assertCaught(
        run -> new InMemoryRandomRunStore(run, memory -> new LiftWithoutLock(memory, run)),
        result -> !result.stranded().isEmpty());
  }

  @Test
  void g5AddingTheKeyOnlyAfterTheStoreAnsweredBreaksTheOrder() {
    assertCaught(
        run -> new InMemoryRandomRunStore(run, KeyAddedAfterTheAnswer::new),
        result -> !result.report().violations().isEmpty());
  }

  @Test
  void g5WithoutReplayDetectionHandledEventsAreLeftOut() {
    assertCaught(
        run -> new InMemoryRandomRunStore(run, NoReplayDetection::new),
        result -> !result.report().violations().isEmpty() && !result.notRunAgain().isEmpty());
  }

  @Test
  void g5TakingACrashForAReplayIsNoticed() {
    var failure =
        assertThrows(
            AssertionError.class,
            () ->
                assertCaught(
                    run -> new InMemoryRandomRunStore(run, CrashIsAReplay::new), result -> false));

    var cause = Stream.iterate((Throwable) failure, Objects::nonNull, Throwable::getCause);
    assertTrue(cause.anyMatch(found -> "Nobody moved progress back".equals(found.getMessage())));
  }

  private static void assertCaught(
      Function<RandomRun, InMemoryRandomRunStore> store, Predicate<Result> isCaught) {
    assertTrue(
        LongStream.rangeClosed(1, 10_000)
            .mapToObj(seed -> RandomRun.of(seed, store::apply))
            .anyMatch(isCaught));
  }

  /** Looks for the key's next event in one step, and lifts the hold in another. */
  private static final class LiftWithoutLock extends InterceptedStore {
    private final InMemoryHoldStore memory;
    private final RandomRun run;

    LiftWithoutLock(InMemoryHoldStore memory, RandomRun run) {
      super(memory);
      this.memory = memory;
      this.run = run;
    }

    @Override
    public Lease succeeded(Lease lease, Duration leaseForNext) {
      boolean lifts = isLast(lease);
      run.pause();
      var next = super.succeeded(lease, leaseForNext);
      if (next == null || !lifts) {
        return next;
      }
      memory.dropHold(lease.partition(), lease.keyHash());
      return null;
    }

    private boolean isLast(Lease lease) {
      return memory.heldEvents(lease.partition()).stream()
          .filter(held -> Arrays.equals(held.keyHash(), lease.keyHash()))
          .allMatch(held -> held.event().position() == lease.event().position());
    }
  }

  /** Takes an event stored exactly at the saved progress for a replay. */
  private static final class CrashIsAReplay extends InterceptedStore {
    CrashIsAReplay(InMemoryHoldStore memory) {
      super(memory);
    }

    @Override
    public Takeover takeOver(GroupPartition partition, long epoch, long savedProgress) {
      return super.takeOver(partition, epoch, savedProgress - 1);
    }
  }

  /** Skips every event that was ever stored, also in a replay. */
  private static final class NoReplayDetection extends InterceptedStore {
    private final Set<Long> stored = new HashSet<>();

    NoReplayDetection(InMemoryHoldStore memory) {
      super(memory);
    }

    @Override
    public Takeover takeOver(GroupPartition partition, long epoch, long savedProgress) {
      var takeover = super.takeOver(partition, epoch, Long.MAX_VALUE);
      return new Takeover(
          takeover.heldKeys(), Set.copyOf(stored), takeover.heldEvents(), null, null);
    }

    @Override
    public void hold(
        GroupPartition partition,
        long epoch,
        byte[] keyHash,
        RawEvent event,
        String error,
        Duration firstRetry) {
      super.hold(partition, epoch, keyHash, event, error, firstRetry);
      stored.add(event.position());
    }

    @Override
    public boolean append(GroupPartition partition, long epoch, byte[] keyHash, RawEvent event) {
      boolean appended = super.append(partition, epoch, keyHash, event);
      if (appended) {
        stored.add(event.position());
      }
      return appended;
    }
  }

  /**
   * Behaves like an owner that adds a key to its list only after the hold's answer. The real owner
   * appends an event that it has just held only if that answer was lost. This version wouldn't
   * append it: it would run the handler. An answer that there is no hold makes the real owner do
   * so.
   */
  private static final class KeyAddedAfterTheAnswer extends InterceptedStore {
    private long epoch;
    private long position = -1;

    KeyAddedAfterTheAnswer(InMemoryHoldStore memory) {
      super(memory);
    }

    @Override
    public void hold(
        GroupPartition partition,
        long epoch,
        byte[] keyHash,
        RawEvent event,
        String error,
        Duration firstRetry) {
      super.hold(partition, epoch, keyHash, event, error, firstRetry);
      this.epoch = epoch;
      this.position = event.position();
    }

    @Override
    public boolean append(GroupPartition partition, long epoch, byte[] keyHash, RawEvent event) {
      boolean answerWasLost = this.epoch == epoch && position == event.position();
      return !answerWasLost && super.append(partition, epoch, keyHash, event);
    }
  }
}
