package io.github.ap3008.orka.core.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.core.testing.InMemoryHoldStore;
import io.github.ap3008.orka.core.testing.OrderChecker;
import io.github.ap3008.orka.core.testing.OrderChecker.Event;
import io.github.ap3008.orka.core.testing.OrderChecker.Guarantee;
import io.github.ap3008.orka.core.testing.OrderChecker.Report;
import io.github.ap3008.orka.core.testing.OrderChecker.Run;
import io.github.ap3008.orka.core.testing.OrderChecker.Violation;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Drives workers round by round, with the real owner in front of them and a fake clock. */
class WorkerTest {

  private static final GroupPartition PARTITION = new GroupPartition("payments", "transfers", 3);
  private static final Duration SECOND = Duration.ofSeconds(1);
  private static final Duration DAY = Duration.ofHours(24);
  private static final Report CLEAN = new Report(List.of(), 0, 0);

  /** The same wait after every failure, for the tests that aren't about it. */
  private static final RetrySettings EVERY_SECOND = everySecond(100);

  private final FakeTiming timing = new FakeTiming();
  private final InMemoryHoldStore memory = new InMemoryHoldStore(timing);
  private final InterceptedStore store = new InterceptedStore(memory);
  private final Worker worker = worker(store, timing, this::handle);
  private final Worker other = worker(memory, timing, this::handle);
  private final List<Event> arrivals = new ArrayList<>();
  private final List<Run> history = new ArrayList<>();

  /** How many more times each event fails, by position. */
  private final Map<Long, Integer> failures = new HashMap<>();

  /** The positions of events that can't be read. */
  private final Set<Long> unreadable = new HashSet<>();

  /** What happens while the handler runs, by position. Only the first run after it is set. */
  private final Map<Long, Runnable> during = new HashMap<>();

  /** A worker takes a failed assertion for a failed handler, so they are kept here too. */
  private final List<AssertionError> failedInHandler = new ArrayList<>();

  private PartitionOwner owner;

  @BeforeEach
  void takeOver() {
    owner =
        PartitionOwner.takeOver(
            memory, PARTITION, () -> 0, saved -> {}, EVERY_SECOND, (full, held) -> {});
  }

  @AfterEach
  void noAssertionFailedInAHandler() {
    assertEquals(List.of(), failedInHandler);
  }

  @Test
  void g2HeldEventsRunInOrderAndTheHoldIsLifted() throws Exception {
    failures.put(0L, 3);
    arrive("sam", "sam", "sam");
    assertFalse(worker.round());

    for (int failure = 2; failure <= 3; failure++) {
      timing.advance(SECOND);
      assertTrue(worker.round());
      assertEquals(failure, memory.heldEvent(PARTITION, 0).orElseThrow().attempts());
      assertFalse(worker.round());
    }
    timing.advance(SECOND);
    assertTrue(worker.round());

    assertEquals(List.of(0L, 0L, 0L, 0L, 1L, 2L), runs());
    assertFalse(worker.round());
    arrive("sam");
    assertEquals(List.of(0L, 0L, 0L, 0L, 1L, 2L, 3L), runs());
    assertEquals(CLEAN, check());
  }

  @Test
  void g2TwoWorkersNeverHoldTheSameKeyAtOnce() throws Exception {
    failures.putAll(Map.of(0L, 1, 1L, 1));
    arrive("sam", "priya");
    timing.advance(SECOND);
    during.put(
        0L,
        () -> {
          assertTrue(round(other));
          assertFalse(round(other));
        });

    assertTrue(worker.round());

    assertEquals(List.of(0L, 1L, 1L, 0L), runs());
    assertFalse(worker.round());
  }

  @Test
  void g2HandlerThatRunsFor95SecondsKeepsItsLease() throws Exception {
    holdSam(1);
    during.put(0L, () -> assertKeptFor(95));

    assertTrue(worker.round());

    assertEquals(List.of(0L, 0L), runs());
    assertTrue(memory.isWiped(PARTITION, 0));
    assertFalse(timing.isRepeating());
  }

  @Test
  void g2ShortRunsThatTogetherOutlastTheLeaseKeepIt() throws Exception {
    holdSam(5);
    for (long position = 0; position < 5; position++) {
      during.put(position, () -> assertKeptFor(9));
    }

    assertTrue(worker.round());

    assertEquals(List.of(0L, 0L, 1L, 2L, 3L, 4L), runs());
  }

  @Test
  void g2FailedRenewalsDoNotStopTheHandler() throws Exception {
    holdSam(1);
    during.put(
        0L,
        () -> {
          store.before = WorkerTest::breakDown;
          assertKeptFor(25);
          store.before = () -> {};
          store.after = WorkerTest::breakDown;
          assertKeptFor(40);
          store.after = () -> {};
        });

    assertTrue(worker.round());

    assertEquals(List.of(0L, 0L), runs());
    assertTrue(memory.isWiped(PARTITION, 0));
  }

  @Test
  void g5LateResultIsThrownAwayAndItsRunIsExcluded() throws Exception {
    assertEquals(new Report(List.of(), 0, 1), finishAfterLosingTheLease(memory));
  }

  @Test
  void g1RecordingALateResultLosesTheEvent() throws Exception {
    var withoutTokenCheck =
        new InterceptedStore(memory) {
          @Override
          public Lease succeeded(Lease lease, Duration leaseForNext) {
            memory.finish(lease.partition(), lease.event().position());
            return null;
          }
        };

    var report = finishAfterLosingTheLease(withoutTokenCheck);

    assertEquals(
        List.of(
            new Violation(Guarantee.G1_NO_LOSS, "sam", List.of(arrivals.get(0))),
            new Violation(
                Guarantee.G2_ORDER_PER_KEY, "sam", List.of(arrivals.get(1), arrivals.get(0)))),
        report.violations());
  }

  @Test
  void g5SuccessWhoseAnswerWasLostIsNotRunAgain() throws Exception {
    holdSam(3);
    for (long position = 0; position < 3; position++) {
      during.put(position, () -> store.after = this::loseOneAnswer);
    }

    assertTrue(worker.round());

    assertEquals(List.of(0L, 0L, 1L, 2L), runs());
    assertFalse(worker.round());
    assertEquals(CLEAN, check());
  }

  @Test
  void g2NextEventNeverStartsUnderAnExpiredLease() throws Exception {
    holdSam(2);
    var back = timing.instant().plusSeconds(101);
    during.put(1L, () -> assertKeptFor(5));
    during.put(0L, () -> store.before = () -> failUntil(back));

    assertTrue(worker.round());

    assertEquals(List.of(0L, 0L, 1L), runs());
    assertEquals(back.plusMillis(1), history.get(2).start());
  }

  @Test
  void g5UnrecordedSuccessIsDroppedOnceTheLeaseIsLost() throws Exception {
    holdSam(1);
    var expiry = timing.instant().plusSeconds(30);
    during.put(
        0L,
        () ->
            store.before =
                () -> {
                  failUntil(expiry);
                  store.before = () -> {};
                  assertTrue(round(other));
                });

    assertTrue(worker.round());

    assertEquals(List.of(0L, 0L, 0L), runs());
    assertFalse(worker.round());
  }

  @Test
  void g1FailureThatCannotBeRecordedRunsAgainOnceTheLeaseExpires() throws Exception {
    failures.put(0L, 2);
    arrive("sam", "sam");
    timing.advance(SECOND);
    during.put(0L, () -> store.before = WorkerTest::breakDown);

    assertThrows(IllegalStateException.class, worker::round);

    store.before = () -> {};
    timing.advance(Duration.ofSeconds(29));
    assertFalse(worker.round());
    timing.advance(SECOND);
    assertTrue(worker.round());
    assertEquals(List.of(0L, 0L, 0L, 1L), runs());
    assertEquals(CLEAN, check());
  }

  @Test
  void g1FailureWhoseAnswerWasLostIsCountedOnce() throws Exception {
    failures.put(0L, 2);
    arrive("sam", "sam");
    timing.advance(SECOND);
    during.put(0L, () -> store.after = this::loseOneAnswer);

    assertThrows(IllegalStateException.class, worker::round);

    assertEquals(2, memory.heldEvent(PARTITION, 0).orElseThrow().attempts());
    timing.advance(SECOND);
    assertTrue(worker.round());
    assertEquals(List.of(0L, 0L, 0L, 1L), runs());
    assertEquals(CLEAN, check());
  }

  @Test
  void g1HundredthFailureNeedsAttentionAndIsNeverClaimed() throws Exception {
    var growing =
        worker(
            store,
            timing,
            this::handle,
            new RetrySettings(SECOND, Duration.ofSeconds(60), 100, 10_000, () -> 0));
    failures.put(0L, 1_000);
    arrive("sam", "sam");

    while (history.size() < 100) {
      assertFalse(needsAttention(0));
      timing.advance(SECOND);
      growing.round();
    }

    var waited = Duration.ZERO;
    for (int i = 1; i < 100; i++) {
      waited = waited.plus(Duration.between(history.get(i - 1).finish(), history.get(i).start()));
    }
    assertEquals(Duration.ofSeconds(5_643), waited);
    assertEquals(100, memory.heldEvent(PARTITION, 0).orElseThrow().attempts());
    assertNeedsAttentionForGood(0);
    arrive("sam");
    assertTrue(memory.heldEvent(PARTITION, 2).isPresent());
    assertEquals(100, history.size());
  }

  @Test
  void g1EachEventHasItsOwnAttempts() throws Exception {
    var limited = worker(store, timing, this::handle, everySecond(3));
    failures.putAll(Map.of(0L, 2, 1L, 2, 2L, 3));
    arrive("sam", "sam", "sam");

    for (int i = 0; i < 10; i++) {
      timing.advance(SECOND);
      limited.round();
    }

    assertEquals(List.of(0L, 0L, 0L, 1L, 1L, 1L, 2L, 2L, 2L), runs());
    assertNeedsAttentionForGood(2);
  }

  @Test
  void g1UnreadableEventBehindAnotherNeedsAttentionOnceAWorkerReachesIt() throws Exception {
    failures.put(0L, 1);
    unreadable.add(1L);
    arrive("sam", "sam", "sam");
    assertFalse(needsAttention(0));
    timing.advance(SECOND);

    assertTrue(worker.round());

    assertEquals(List.of(0L, 0L, 1L), runs());
    var held = memory.heldEvent(PARTITION, 1).orElseThrow();
    assertEquals(1, held.attempts());
    assertEquals("java.lang.IllegalArgumentException: not JSON", held.error());
    assertNeedsAttentionForGood(1);
  }

  @Test
  void g1LastFailureWhoseAnswerWasLostStillNeedsAttention() throws Exception {
    var limited = worker(store, timing, this::handle, everySecond(2));
    failures.put(0L, 10);
    arrive("sam");
    timing.advance(SECOND);
    during.put(0L, () -> store.after = this::loseOneAnswer);

    assertThrows(IllegalStateException.class, limited::round);

    assertEquals(2, memory.heldEvent(PARTITION, 0).orElseThrow().attempts());
    assertNeedsAttentionForGood(0);
  }

  @Test
  void g1LastFailureThatCannotBeRecordedRunsAgainAndThenNeedsAttention() throws Exception {
    var limited = worker(store, timing, this::handle, everySecond(2));
    failures.put(0L, 10);
    arrive("sam");
    timing.advance(SECOND);
    during.put(0L, () -> store.before = WorkerTest::breakDown);
    assertThrows(IllegalStateException.class, limited::round);
    store.before = () -> {};
    assertFalse(needsAttention(0));

    timing.advance(Duration.ofSeconds(30));
    assertTrue(limited.round());

    assertEquals(List.of(0L, 0L, 0L), runs());
    assertEquals(2, memory.heldEvent(PARTITION, 0).orElseThrow().attempts());
    assertNeedsAttentionForGood(0);
  }

  @Test
  void g4ClaimWhoseAnswerWasLostOnlyDelaysTheKey() throws Exception {
    holdSam(1);
    store.after = this::loseOneAnswer;

    assertThrows(IllegalStateException.class, worker::round);

    timing.advance(Duration.ofSeconds(29));
    assertFalse(worker.round());
    timing.advance(SECOND);
    assertTrue(worker.round());
    assertEquals(List.of(0L, 0L), runs());
  }

  @Test
  void g3OtherKeysGetATurnAfter100Events() throws Exception {
    failures.putAll(Map.of(0L, 1, 150L, 1));
    arrive(Collections.nCopies(150, "sam").toArray(String[]::new));
    arrive("priya");
    timing.advance(SECOND);
    history.clear();

    while (worker.round()) {}

    var runs = runs();
    assertEquals(151, runs.size());
    assertEquals(99L, runs.get(99));
    assertEquals(150L, runs.get(100));
    assertEquals(100L, runs.get(101));
    assertEquals(CLEAN, check());
  }

  @Test
  void g2EventsWithoutAKeyAreHeldAndLiftedAlone() throws Exception {
    failures.putAll(Map.of(0L, 2, 1L, 1));
    arrive(null, null);
    timing.advance(SECOND);

    assertTrue(worker.round());
    assertTrue(worker.round());

    assertFalse(worker.round());
    assertEquals(List.of(0L, 1L, 0L, 1L), runs());
    assertTrue(memory.isWiped(PARTITION, 1));
  }

  @Test
  void g1AnyThrowableIsAFailureExceptOutOfMemory() throws Exception {
    holdSam(1);
    Error[] thrown = {new StackOverflowError()};
    var throwing =
        worker(
            memory,
            timing,
            (partition, event) -> {
              throw thrown[0];
            });

    assertTrue(throwing.round());
    var held = memory.heldEvent(PARTITION, 0).orElseThrow();
    assertEquals(2, held.attempts());
    assertEquals("java.lang.StackOverflowError", held.error());

    thrown[0] = new OutOfMemoryError();
    timing.advance(SECOND);
    assertSame(thrown[0], assertThrows(OutOfMemoryError.class, throwing::round));
    assertEquals(2, memory.heldEvent(PARTITION, 0).orElseThrow().attempts());
    assertFalse(timing.isRepeating());
  }

  /**
   * A worker freezes for 31 s while it runs Sam's first event. Another worker claims the key, and
   * its run of that event fails. Then the first one wakes up, and its own run succeeds.
   */
  private Report finishAfterLosingTheLease(LeaseStore storeOfFrozen) throws Exception {
    holdSam(2);
    failures.put(0L, 1);
    var frozenTiming =
        new FakeTiming() {
          @Override
          public Runnable every(Duration interval, Runnable action) {
            return () -> {};
          }
        };
    var frozen =
        worker(
            storeOfFrozen,
            frozenTiming,
            (partition, event) -> {
              var start = timing.instant();
              timing.advance(Duration.ofSeconds(31));
              assertTrue(other.round());
              record(event.position(), start, true, true);
            });

    assertTrue(frozen.round());
    timing.advance(SECOND);
    assertTrue(other.round());
    assertFalse(other.round());
    return check();
  }

  private static RetrySettings everySecond(int maxAttempts) {
    return new RetrySettings(SECOND, SECOND, maxAttempts, 10_000, () -> 0);
  }

  private Worker worker(LeaseStore store, Timing timing, Worker.Handler handler) {
    return worker(store, timing, handler, EVERY_SECOND);
  }

  private Worker worker(
      LeaseStore store, Timing timing, Worker.Handler handler, RetrySettings settings) {
    Worker.Handler watched =
        (partition, event) -> {
          try {
            handler.handle(partition, event);
          } catch (AssertionError e) {
            failedInHandler.add(e);
            throw e;
          }
        };
    return new Worker(store, "payments", "transfers", watched, timing, settings);
  }

  /** Holds Sam's first events, and makes them due. */
  private void holdSam(int events) {
    failures.put(0L, 1);
    arrive(Collections.nCopies(events, "sam").toArray(String[]::new));
    timing.advance(SECOND);
  }

  private void arrive(String... keys) {
    for (var key : keys) {
      long position = arrivals.size();
      arrivals.add(new Event(key == null ? "none" + position : key, position));
      var event =
          new RawEvent(
              position,
              0,
              "CreateTime",
              null,
              key == null ? null : key.getBytes(UTF_8),
              null,
              List.of());
      owner.arrived(event, () -> handle(PARTITION, event));
    }
  }

  private void handle(GroupPartition partition, RawEvent event) throws UnreadableEventException {
    assertEquals(PARTITION, partition);
    var start = timing.instant();
    var happening = during.remove(event.position());
    if (happening != null) {
      happening.run();
    }
    timing.advance(Duration.ofMillis(1));
    if (unreadable.contains(event.position())) {
      record(event.position(), start, false, false);
      throw new UnreadableEventException(new IllegalArgumentException("not JSON"));
    }
    boolean fails = failures.merge(event.position(), -1, Integer::sum) >= 0;
    record(event.position(), start, !fails, false);
    if (fails) {
      throw new IllegalStateException();
    }
  }

  private void record(long position, Instant start, boolean succeeded, boolean leaseLost) {
    history.add(
        new Run(arrivals.get((int) position), start, timing.instant(), succeeded, leaseLost));
  }

  private void assertKeptFor(int seconds) {
    for (int second = 0; second < seconds; second++) {
      timing.advance(SECOND);
      assertFalse(round(other));
    }
  }

  private boolean needsAttention(long position) {
    return memory.needsAttention(
        PARTITION, memory.heldEvent(PARTITION, position).orElseThrow().keyHash());
  }

  private void assertNeedsAttentionForGood(long position) {
    assertTrue(needsAttention(position));
    timing.advance(DAY);
    assertFalse(round(worker));
    assertFalse(round(other));
  }

  private void failUntil(Instant back) {
    if (timing.instant().isBefore(back)) {
      breakDown();
    }
  }

  private void loseOneAnswer() {
    store.after = () -> {};
    breakDown();
  }

  private static void breakDown() {
    throw new IllegalStateException();
  }

  private static boolean round(Worker worker) {
    try {
      return worker.round();
    } catch (InterruptedException e) {
      throw new AssertionError(e);
    }
  }

  private List<Long> runs() {
    return history.stream().map(run -> run.event().number()).toList();
  }

  private Report check() {
    return OrderChecker.check(arrivals, history, Map.of(), Set.of());
  }
}
