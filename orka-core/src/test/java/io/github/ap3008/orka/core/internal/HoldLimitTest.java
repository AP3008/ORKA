package io.github.ap3008.orka.core.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.stream.Collectors.toSet;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.github.ap3008.orka.core.testing.InMemoryHoldStore;
import io.github.ap3008.orka.core.testing.OrderChecker;
import io.github.ap3008.orka.core.testing.OrderChecker.Event;
import io.github.ap3008.orka.core.testing.OrderChecker.Report;
import io.github.ap3008.orka.core.testing.OrderChecker.Run;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** A partition that may hold 10 events (ADR 0010), with the real owner and worker. */
class HoldLimitTest {

  private static final GroupPartition PARTITION = new GroupPartition("payments", "transfers", 3);
  private static final Duration SECOND = Duration.ofSeconds(1);

  private final FakeTiming timing = new FakeTiming();
  private final InMemoryHoldStore memory = new InMemoryHoldStore(timing);
  private final InterceptedStore store = new InterceptedStore(memory);
  private final List<Long> progress = new ArrayList<>();
  private final List<Integer> reports = new ArrayList<>();
  private final List<Event> arrivals = new ArrayList<>();
  private final List<Run> history = new ArrayList<>();
  private final Set<Long> failing = new HashSet<>();
  private PartitionOwner owner;

  @BeforeEach
  void takeOver() {
    owner = takeOver(10);
  }

  private PartitionOwner takeOver(int limit) {
    return takeOver(limit, 0);
  }

  private PartitionOwner takeOver(int limit, long savedProgress) {
    return PartitionOwner.takeOver(
        store,
        PARTITION,
        () -> savedProgress,
        progress::add,
        settings(limit),
        (partition, heldEvents) -> {
          assertEquals(PARTITION, partition);
          reports.add(heldEvents);
        });
  }

  @Test
  void g1EleventhEventToHoldIsRefusedAndNothingIsStoredOrPassed() {
    holdSam(10);
    failing.add(11L);

    assertRefused(10, "sam");
    assertRefused(11, "priya");

    assertEquals(10, heldEvents());
    assertEquals(10, progress.size());
    assertEquals(Set.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L), stored());
    assertEquals(List.of(0L, 11L), runs());
  }

  /** Workers wait until the replay is over, so a full partition could never make room. */
  @Test
  void g4FullPartitionGetsThroughAReplay() throws Exception {
    arrive(0, "sam");
    failing.add(1L);
    for (long position = 1; position <= 10; position++) {
      arrive(position, "sam");
    }
    assertRefused(11, "sam");
    failing.clear();
    reports.clear();
    history.clear();

    owner = takeOver(10, 0);
    arrive(0, "sam");
    assertEquals(11, heldEvents());
    for (long position = 1; position <= 10; position++) {
      arrive(position, "sam");
    }

    assertEquals(List.of(10), reports);
    assertRefused(11, "sam");
    timing.advance(SECOND);
    assertTrue(worker().round());
    arrive(11, "sam");
    assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L, 11L), runs());
  }

  @Test
  void g2HealthyEventsRunAtTheLimitWithoutAStoreCall() {
    holdSam(10);
    store.before = () -> fail("called the store");

    arrive(10, "priya");
    arrive(11, null);

    assertEquals(List.of(0L, 10L, 11L), runs());
  }

  @Test
  void g2EventOfALiftedHoldRunsAtTheLimit() {
    failing.add(0L);
    arrive(0, "priya");
    failing.add(1L);
    for (long position = 1; position <= 9; position++) {
      arrive(position, "sam");
    }
    memory.finish(PARTITION, 0);
    failing.add(10L);
    arrive(10, "lee");
    assertEquals(10, heldEvents());

    arrive(11, "priya");

    assertEquals(List.of(0L, 1L, 10L, 11L), runs());
    assertEquals(10, heldEvents());
  }

  @Test
  void g2RefusedEventIsStoredInOrderOnceAWorkerHasHandledOne() throws Exception {
    holdSam(10);
    assertRefused(10, "sam");
    failing.clear();
    failing.add(1L);
    timing.advance(SECOND);

    assertTrue(worker().round());
    arrive(10, "sam");

    assertEquals(10, heldEvents());
    assertRefused(11, "sam");
    failing.clear();
    timing.advance(SECOND);
    assertTrue(worker().round());
    arrive(11, "sam");
    assertEquals(0, heldEvents());
    assertEquals(List.of(0L, 0L, 1L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L, 11L), runs());
    assertEquals(
        new Report(List.of(), 0, 0), OrderChecker.check(arrivals, history, Map.of(), Set.of()));
  }

  @Test
  void g1AlmostFullIsReportedOnceAndAgainOnlyAfterDroppingBelow80Percent() {
    holdSam(7);
    assertEquals(List.of(), reports);
    arrive(7, "sam");
    assertEquals(List.of(8), reports);
    arrive(8, "sam");
    memory.finish(PARTITION, 0);
    arrive(9, "sam");
    assertEquals(List.of(8), reports);

    memory.finish(PARTITION, 1);
    memory.finish(PARTITION, 2);
    arrive(10, "sam");

    assertEquals(8, heldEvents());
    assertEquals(List.of(8, 8), reports);
  }

  @Test
  void g1EventsThatWorkersHandledAreNotReported() {
    holdSam(7);
    for (long position = 0; position < 6; position++) {
      memory.finish(PARTITION, position);
    }

    arrive(7, "sam");

    assertEquals(2, heldEvents());
    assertEquals(List.of(), reports);
  }

  @Test
  void g1NewOwnerStartsWithTheRightCount() {
    holdSam(9);
    memory.finish(PARTITION, 0);
    reports.clear();

    owner = takeOver(10, 9);
    assertEquals(List.of(8), reports);
    arrive(9, "sam");
    arrive(10, "sam");

    assertRefused(11, "sam");
    assertEquals(10, heldEvents());
  }

  @Test
  void g1PartitionAboveALoweredLimitRefusesUntilThereIsRoom() {
    holdSam(10);
    owner = takeOver(5, 10);

    assertRefused(10, "sam");
    for (long position = 0; position < 5; position++) {
      memory.finish(PARTITION, position);
    }
    assertRefused(10, "sam");
    memory.finish(PARTITION, 5);
    arrive(10, "sam");

    assertEquals(5, heldEvents());
  }

  @Test
  void g1LimitOfOneHoldsOneEvent() {
    owner = takeOver(1);
    holdSam(1);

    assertRefused(1, "sam");

    assertEquals(List.of(1), reports);
    assertEquals(1, heldEvents());
  }

  @Test
  void g1EventWhoseAnswerWasLostIsCountedOnceAndNeedsNoRoom() {
    holdSam(3);
    loseTheAnswer(3);
    arrive(3, "sam");
    for (long position = 4; position < 7; position++) {
      arrive(position, "sam");
    }
    assertEquals(List.of(), reports);
    arrive(7, "sam");
    assertEquals(List.of(8), reports);
    arrive(8, "sam");
    loseTheAnswer(9);

    arrive(9, "sam");

    assertRefused(10, "sam");
    assertEquals(10, heldEvents());
  }

  @Test
  void g1EventWhoseAnswerWasLostIsNotCountedTwiceForTheReport() {
    holdSam(7);
    loseTheAnswer(7);
    memory.finish(PARTITION, 0);

    arrive(7, "sam");

    assertEquals(7, heldEvents());
    assertEquals(List.of(), reports);
  }

  @Test
  void g2EventRunsIfItsHoldIsLiftedRightAfterTheCount() {
    failing.add(0L);
    arrive(0, "priya");
    failing.add(1L);
    for (long position = 1; position <= 8; position++) {
      arrive(position, "sam");
    }
    store.after =
        () -> {
          store.after = () -> {};
          memory.finish(PARTITION, 0);
        };

    arrive(9, "priya");

    assertEquals(List.of(0L, 1L, 9L), runs());
    assertEquals(8, heldEvents());
  }

  @Test
  void g1FailedCountFallsBackAndTheEventCanBeOfferedAgain() {
    holdSam(9);
    store.before = HoldLimitTest::breakDown;
    assertThrows(FallbackException.class, () -> arrive(9, "sam"));
    store.before = () -> {};

    arrive(9, "sam");

    assertEquals(10, heldEvents());
  }

  private static RetrySettings settings(int limit) {
    return new RetrySettings(SECOND, SECOND, 100, limit, () -> 0);
  }

  private Worker worker() {
    return new Worker(
        store, "payments", "transfers", (partition, event) -> run(event), timing, settings(10));
  }

  /** Holds Sam's first events, all behind the one at position 0. */
  private void holdSam(int events) {
    failing.add(0L);
    for (long position = 0; position < events; position++) {
      arrive(position, "sam");
    }
  }

  /** The store's last call for this event takes effect, but the owner never hears of it. */
  private void loseTheAnswer(long position) {
    store.after =
        () -> {
          if (memory.heldEvent(PARTITION, position).isPresent()) {
            breakDown();
          }
        };
    assertThrows(FallbackException.class, () -> arrive(position, "sam"));
    store.after = () -> {};
  }

  private static void breakDown() {
    throw new IllegalStateException();
  }

  private void assertRefused(long position, String key) {
    var refused = assertThrows(FallbackException.class, () -> arrive(position, key));
    assertNull(refused.getCause());
  }

  private void arrive(long position, String key) {
    var arrival = new Event(key == null ? "none" + position : key, position);
    if (!arrivals.contains(arrival)) {
      arrivals.add(arrival);
    }
    var event =
        new RawEvent(
            position,
            0,
            "CreateTime",
            null,
            key == null ? null : key.getBytes(UTF_8),
            null,
            List.of());
    owner.arrived(event, () -> run(event));
  }

  private void run(RawEvent event) {
    boolean fails = failing.contains(event.position());
    var arrival =
        arrivals.stream().filter(one -> one.number() == event.position()).findFirst().orElseThrow();
    history.add(new Run(arrival, timing.instant(), timing.instant(), !fails, false));
    if (fails) {
      throw new IllegalStateException();
    }
  }

  private List<Long> runs() {
    return history.stream().map(run -> run.event().number()).toList();
  }

  private int heldEvents() {
    return (int)
        arrivals.stream()
            .filter(event -> memory.heldEvent(PARTITION, event.number()).isPresent())
            .count();
  }

  private Set<Long> stored() {
    return memory.heldEvents(PARTITION).stream()
        .map(held -> held.event().position())
        .collect(toSet());
  }
}
