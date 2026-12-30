package io.github.ap3008.orka.core.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.ap3008.orka.core.testing.InMemoryHoldStore;
import io.github.ap3008.orka.core.testing.OrderChecker;
import io.github.ap3008.orka.core.testing.OrderChecker.Event;
import io.github.ap3008.orka.core.testing.OrderChecker.Guarantee;
import io.github.ap3008.orka.core.testing.OrderChecker.Report;
import io.github.ap3008.orka.core.testing.OrderChecker.Run;
import io.github.ap3008.orka.core.testing.OrderChecker.Violation;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.LongConsumer;
import org.junit.jupiter.api.Test;

/**
 * Forces the timing that each safeguard exists for. The broken versions are built around the real
 * owner, so the published code needs no switch.
 */
class SafeguardTest {

  private static final GroupPartition PARTITION = new GroupPartition("payments", "transfers", 0);
  private static final List<Event> ARRIVALS =
      List.of(new Event("sam", 0), new Event("sam", 1), new Event("sam", 2), new Event("sam", 3));
  private static final Report CLEAN = new Report(List.of(), 0, 0);

  private final InMemoryHoldStore memory = new InMemoryHoldStore();
  private final List<Run> history = new ArrayList<>();
  private long progress;

  @Test
  void g5CrashAfterStoringKeepsTheOrder() {
    assertEquals(CLEAN, crashAfterStoring(new InterceptedStore(memory), this::saveProgress));
  }

  @Test
  void g5StoringBeforeSavingProgressRunsAnOlderEventLast() {
    var jump = List.of(ARRIVALS.get(1), ARRIVALS.get(3));

    var report = crashAfterStoring(new InterceptedStore(memory), lostInTheCrash -> {});

    assertEquals(
        List.of(new Violation(Guarantee.G5_REPEATS_IN_ORDER, "sam", jump)), report.violations());
  }

  @Test
  void g5NotSkippingStoredEventsRunsAFinishedEventAgain() {
    var store =
        new InterceptedStore(memory) {
          @Override
          public Takeover takeOver(GroupPartition partition, long savedProgress) {
            assertEquals(progress, savedProgress);
            var takeover = super.takeOver(partition, savedProgress);
            return new Takeover(
                takeover.epoch(), takeover.heldKeys(), Set.of(), takeover.heldEvents());
          }
        };

    assertEquals(new Report(List.of(), 1, 0), crashAfterStoring(store, this::saveProgress));
  }

  @Test
  void g5HoldWhoseAnswerWasLostKeepsTheOrder() {
    var store = new InterceptedStore(memory);
    var owner =
        PartitionOwner.takeOver(
            store, PARTITION, 0, this::saveProgress, RetrySettings.DEFAULTS, (full, held) -> {});
    store.after = SafeguardTest::loseTheAnswer;
    assertThrows(FallbackException.class, () -> deliver(owner, 1));

    store.after = () -> {};
    deliver(owner, -1);
    for (long position = 1; position < ARRIVALS.size(); position++) {
      if (memory.heldEvent(PARTITION, position).isPresent()) {
        finishAsWorker(position);
      }
    }

    assertEquals(CLEAN, OrderChecker.check(ARRIVALS, history, Map.of(), Set.of()));
  }

  /**
   * Event 2 fails and the process dies right after storing it. A worker finishes it, and Kafka
   * delivers from the saved progress to a new owner.
   */
  private Report crashAfterStoring(InterceptedStore store, LongConsumer saveProgress) {
    var owner =
        PartitionOwner.takeOver(
            store, PARTITION, 0, saveProgress, RetrySettings.DEFAULTS, (full, held) -> {});
    store.after = SafeguardTest::crash;
    assertThrows(Crash.class, () -> deliver(owner, 2));

    finishAsWorker(2);

    store.after = () -> {};
    deliver(
        PartitionOwner.takeOver(
            store,
            PARTITION,
            progress,
            this::saveProgress,
            RetrySettings.DEFAULTS,
            (full, held) -> {}),
        -1);
    return OrderChecker.check(ARRIVALS, history, Map.of(), Set.of());
  }

  private void deliver(PartitionOwner owner, long failing) {
    for (long position = progress; position < ARRIVALS.size(); position++) {
      long current = position;
      owner.arrived(
          new RawEvent(position, 0, new byte[] {1}, null, List.of()),
          () -> {
            run(current, current != failing);
            if (current == failing) {
              throw new IllegalStateException();
            }
          });
    }
  }

  private void finishAsWorker(long position) {
    run(position, true);
    memory.finish(PARTITION, position);
  }

  private void run(long position, boolean succeeded) {
    var time = Instant.ofEpochSecond(history.size());
    history.add(new Run(ARRIVALS.get((int) position), time, time, succeeded, false));
  }

  private void saveProgress(long position) {
    progress = position;
  }

  private static void crash() {
    throw new Crash();
  }

  private static void loseTheAnswer() {
    throw new IllegalStateException();
  }

  private static final class Crash extends Error {
    private static final long serialVersionUID = 1L;
  }
}
