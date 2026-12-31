package io.github.ap3008.orka.core.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.github.ap3008.orka.core.internal.OperatorStore.State;
import io.github.ap3008.orka.core.testing.InMemoryHoldStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.LongSupplier;
import org.junit.jupiter.api.Test;

/** Moves progress back (ADR 0009), with the real owner and worker and a topic in memory. */
class ReplayTest {

  private static final GroupPartition PARTITION = new GroupPartition("payments", "transfers", 3);
  private static final Duration SECOND = Duration.ofSeconds(1);
  private static final RetrySettings SETTINGS =
      new RetrySettings(SECOND, SECOND, 2, 10_000, () -> 0);

  private final FakeTiming timing = new FakeTiming();
  private final InMemoryHoldStore memory = new InMemoryHoldStore(timing);
  private final InterceptedStore store = new InterceptedStore(memory);
  private final Worker worker =
      new Worker(
          store,
          "payments",
          "transfers",
          (partition, event) -> handle(event.position()),
          timing,
          SETTINGS);

  /** The keys of the events in Kafka, by position. */
  private final TreeMap<Long, String> topic = new TreeMap<>();

  /** How many more times each event fails, by position. */
  private final Map<Long, Integer> failures = new HashMap<>();

  /** What happens while the handler runs, once, by position. */
  private final Map<Long, Runnable> during = new HashMap<>();

  private final List<Long> runs = new ArrayList<>();

  /** What the owners reported. */
  private final List<String> replays = new ArrayList<>();

  private final PartitionOwner.Listener listener =
      new PartitionOwner.Listener() {
        @Override
        public void almostFull(GroupPartition partition, int heldEvents) {}

        @Override
        public void replayStarted(GroupPartition partition, long from, long until) {
          replays.add("start " + from + " to " + until);
        }

        @Override
        public void replayEnded(GroupPartition partition, long position) {
          replays.add("end " + position);
        }
      };

  private Runnable beforeSaving = () -> {};
  private PartitionOwner owner;
  private long progress;
  private long next;

  @Test
  void g5HandledEventsRunAgainInOrder() throws Exception {
    publish("sam", "sam", "sam", "sam", "sam");
    failures.put(2L, 1);
    startFrom(1);
    deliver(5);
    retry();
    assertEquals(List.of(1L, 2L, 2L, 3L, 4L, 5L), runs);

    replayFrom(2);
    deliver(5);

    assertEquals(List.of(2L, 3L, 4L, 5L), runs);
    assertEquals(List.of("start 2 to 5", "end 5"), replays);
  }

  @Test
  void g2HeldEventRunsAfterTheOlderOnesOfItsKey() throws Exception {
    holdSamsFourthEvent();

    replayFrom(1);
    deliver(3);
    assertNothingToRetry();
    deliver(4);
    retry();

    assertEquals(List.of(1L, 2L, 3L, 4L), runs);
    assertEquals(Set.of(), memory.holds(PARTITION));
  }

  @Test
  void g3HealthyKeysRunDuringAReplayWithoutAStoreCall() {
    publish("priya", "priya", "sam");
    failures.put(3L, 1);
    startFrom(1);
    deliver(3);
    replayFrom(1);
    store.before = () -> fail("called the store");

    deliver(2);

    assertEquals(List.of(1L, 2L), runs);
  }

  @Test
  void g5EventThatAWorkerFinishesDuringTheReplayRunsAgainInItsPlace() throws Exception {
    holdSamsFourthEvent();
    during.put(
        4L,
        () -> {
          replayFrom(1);
          deliver(3);
        });

    retry();
    assertNothingToRetry();
    deliver(4);
    retry();

    assertEquals(List.of(4L, 1L, 2L, 3L, 4L), runs);
  }

  /** The replay is over by then, so its mark alone can't tell that the result is too old. */
  @Test
  void g5SuccessDuringTheReplayIsNotRecordedAfterItEnded() throws Exception {
    holdSamsFourthEvent();
    during.put(
        4L,
        () -> {
          replayFrom(1);
          deliver(3);
          store.before =
              () -> {
                store.before = () -> {};
                deliver(4);
              };
        });

    retry();
    retry();

    assertEquals(List.of(4L, 1L, 2L, 3L, 4L), runs);
  }

  @Test
  void g1SkippedEventStaysSkipped() throws Exception {
    skipSamsFirstEventAndHandleTheOthers();

    replayFrom(1);
    deliver(3);

    assertEquals(List.of(2L, 3L), runs);
  }

  @Test
  void g1NotSkippingStoredEventsRunsAnEventThatAnOperatorSkipped() throws Exception {
    skipSamsFirstEventAndHandleTheOthers();
    var version =
        new InterceptedStore(memory) {
          @Override
          public Takeover takeOver(GroupPartition partition, long epoch, long savedProgress) {
            var takeover = super.takeOver(partition, epoch, savedProgress);
            return new Takeover(
                takeover.heldKeys(),
                Set.of(),
                takeover.heldEvents(),
                takeover.replayUntil(),
                takeover.previousReplayUntil());
          }
        };

    startFrom(1, version);
    deliver(3);

    assertEquals(List.of(1L, 2L, 3L), runs);
  }

  /**
   * Sam's event 4 was the last one of the replay, but the topic is compacted and no longer has it.
   * So progress is saved past it before the event that ends the replay is stored.
   */
  @Test
  void g4CrashAfterSavingProgressPastTheReplayLeavesNoKeyWaiting() throws Exception {
    holdSamsFourthEvent();
    topic.remove(4L);
    topic.put(5L, "priya");
    failures.put(5L, 1);
    replayFrom(1);
    deliver(3);
    store.before = ReplayTest::crash;
    assertThrows(Crash.class, () -> deliver(5));
    store.before = () -> {};
    assertEquals(5, progress);
    assertNothingToRetry();

    startFrom(progress);
    runs.clear();
    retry();

    assertEquals(List.of(1L, 2L, 3L, 4L), runs);
    assertEquals(List.of("start 1 to 4", "end 5"), replays);
  }

  @Test
  void g5OrdinaryCrashIsNoReplay() throws Exception {
    publish("priya", "sam", "lee");
    failures.putAll(Map.of(1L, 1, 2L, 1));
    startFrom(1);
    deliver(1);
    store.after = ReplayTest::crash;
    assertThrows(Crash.class, () -> deliver(2));
    store.after = () -> {};
    memory.finish(PARTITION, 2);
    runs.clear();

    startFrom(progress);
    retry();
    deliver(3);

    assertEquals(List.of(1L, 3L), runs);
    assertEquals(List.of(), replays);
  }

  @Test
  void g5ReplayGoesOnAfterACrashInItsMiddleAndAtItsLastEvent() throws Exception {
    holdSamsFourthEvent();
    replayFrom(1);
    deliver(2);

    startFrom(3);
    assertNothingToRetry();
    deliver(3);
    startFrom(4);
    assertNothingToRetry();
    deliver(4);
    retry();

    assertEquals(List.of(1L, 2L, 3L, 4L), runs);
    assertEquals(List.of("start 1 to 4", "end 4"), replays);
  }

  @Test
  void g4CrashBetweenSavingTheLastPositionAndEndingTheReplayIsRepaired() throws Exception {
    replaySamUntilTheLastEvent();
    store.before = ReplayTest::crash;
    assertThrows(Crash.class, () -> deliver(4));
    store.before = () -> {};
    assertEquals(4, progress);
    assertNothingToRetry();

    startFrom(progress);
    deliver(4);
    retry();

    assertEquals(List.of(1L, 2L, 3L, 4L), runs);
    assertEquals(List.of("start 1 to 4", "end 4"), replays);
  }

  @Test
  void g4TakeoverBetweenSavingTheLastPositionAndEndingTheReplayIsNoticed() throws Exception {
    replaySamUntilTheLastEvent();
    store.before =
        () -> {
          assertEquals(4, progress);
          store.before = () -> {};
          memory.takeOver(PARTITION, memory.raiseEpoch(PARTITION), progress);
        };

    assertThrows(PartitionLostException.class, () -> deliver(4));
    startFrom(progress);
    deliver(4);
    retry();

    assertEquals(List.of(1L, 2L, 3L, 4L), runs);
  }

  /** The owner doesn't run or store the last event, but it must end the replay all the same. */
  @Test
  void g4SkippedLastEventEndsTheReplayAlsoAfterACrash() throws Exception {
    publish("priya", "sam", "lee");
    failures.putAll(Map.of(2L, 1, 3L, 1));
    startFrom(1);
    deliver(3);
    skip(3);
    replayFrom(1);
    deliver(2);
    store.before = ReplayTest::crash;
    assertThrows(Crash.class, () -> deliver(3));
    store.before = () -> {};
    assertEquals(3, progress);

    startFrom(progress);
    assertNothingToRetry();
    deliver(3);
    retry();

    assertEquals(List.of(1L, 2L), runs);
  }

  @Test
  void g4ReplayWhoseLastPositionCouldNotBeSavedEndsWhenTheEventIsOfferedAgain() throws Exception {
    replaySamUntilTheLastEvent();
    beforeSaving = ReplayTest::refuse;
    assertThrows(FallbackException.class, () -> deliver(4));
    assertNothingToRetry();
    beforeSaving = () -> {};

    deliver(4);
    retry();

    assertEquals(List.of(1L, 2L, 3L, 4L), runs);
    assertEquals(List.of("start 1 to 4", "end 4"), replays);
  }

  /** Until the real owner stores something, it doesn't notice that it lost its epoch. */
  @Test
  void g4TakeoverRightAfterAReplayEndedDoesNotFindItAgain() throws Exception {
    replaySamUntilTheLastEvent();
    beforeSaving = () -> assertNothingToRetry();
    owner.arrived(event(4), () -> handle(4));

    assertNull(memory.takeOver(PARTITION, memory.raiseEpoch(PARTITION), progress).replayUntil());
    retry();

    assertEquals(List.of(1L, 2L, 3L, 4L), runs);
  }

  @Test
  void g2InstanceThatLostThePartitionCannotEndTheReplay() {
    replaySamUntilTheLastEvent();
    beforeSaving = ReplayTest::refuse;

    assertThrows(FallbackException.class, () -> owner.arrived(event(4), () -> handle(4)));

    assertNothingToRetry();
    assertEquals(List.of("start 1 to 4"), replays);
  }

  /** It read progress 2 and then froze, while the real owner carried on. */
  @Test
  void g4ProgressReadBeforeTheTakeoverLooksLikeAReplayThatNobodyEnds() {
    holdSamsFourthEvent();
    timing.advance(SECOND);

    takeOver(store, () -> 2);
    topic.put(5L, "priya");
    deliver(5);

    assertNothingToRetry();
  }

  @Test
  void g4ProgressIsReadAfterNoEarlierOwnerCanStore() throws Exception {
    publish("sam");
    failures.put(1L, 1);
    startFrom(1);

    takeOver(
        store,
        () -> {
          assertThrows(PartitionLostException.class, () -> deliver(1));
          return progress;
        });

    assertEquals(Set.of(), memory.holds(PARTITION));
  }

  @Test
  void g2OperatorsRetryDoesNotStartAKeyDuringTheReplay() throws Exception {
    holdSamsFourthEvent();
    failures.put(4L, 1);
    retry();
    var sam = onlyKey();
    assertEquals(State.NEEDS_ATTENTION, sam.state());
    replayFrom(1);
    deliver(3);

    var replaying = onlyKey();
    assertEquals(State.NEEDS_ATTENTION, replaying.state());
    assertEquals(1, replaying.oldestPosition());
    assertEquals(0, replaying.attempts());
    assertNull(replaying.error());
    assertEquals(OperatorStore.Retry.DUE, memory.retry(PARTITION, sam.keyHash()));
    assertNothingToRetry();
    deliver(4);
    retry();

    assertEquals(List.of(1L, 2L, 3L, 4L), runs);
  }

  @Test
  void g4ReplayThatCouldNotBeEndedEndsWhenTheEventIsOfferedAgain() throws Exception {
    publish("priya", "sam", "priya");
    failures.put(2L, 1);
    startFrom(1);
    deliver(2);
    topic.remove(2L);
    replayFrom(1);
    deliver(1);
    store.before = ReplayTest::refuse;
    assertThrows(FallbackException.class, () -> deliver(3));
    store.before = () -> {};

    deliver(3);
    retry();

    assertEquals(List.of(1L, 3L, 3L, 2L), runs);
  }

  private void publish(String... keys) {
    for (var key : keys) {
      topic.put(topic.size() + 1L, key);
    }
  }

  private void holdSamsFourthEvent() {
    publish("sam", "sam", "sam", "sam");
    failures.put(4L, 1);
    startFrom(1);
    deliver(4);
    runs.clear();
  }

  private void replaySamUntilTheLastEvent() {
    holdSamsFourthEvent();
    replayFrom(1);
    deliver(3);
  }

  private void skipSamsFirstEventAndHandleTheOthers() throws Exception {
    publish("sam", "sam", "sam");
    failures.put(1L, 1);
    startFrom(1);
    deliver(3);
    skip(1);
    retry();
    runs.clear();
  }

  private void skip(long position) {
    var key =
        memory.list("payments", "transfers", false, null, 10).stream()
            .filter(held -> held.oldestPosition() == position)
            .findFirst()
            .orElseThrow();
    memory.skip(PARTITION, key.keyHash(), position, "Ada", "bad data");
  }

  private void replayFrom(long position) {
    runs.clear();
    startFrom(position);
  }

  private void startFrom(long position) {
    startFrom(position, store);
  }

  private void startFrom(long position, InterceptedStore version) {
    progress = position;
    next = position;
    owner = takeOver(version, () -> progress);
  }

  private PartitionOwner takeOver(HoldStore version, LongSupplier savedProgress) {
    return PartitionOwner.takeOver(
        version, PARTITION, savedProgress, this::saveProgress, SETTINGS, listener);
  }

  /** Delivers what the topic still has, up to a position, and saves progress after each event. */
  private void deliver(long last) {
    while (next <= last) {
      long position = next;
      if (topic.containsKey(position)) {
        owner.arrived(event(position), () -> handle(position));
      }
      next++;
      progress = next;
    }
  }

  private RawEvent event(long position) {
    return new RawEvent(
        position, 0, "CreateTime", null, topic.get(position).getBytes(UTF_8), null, List.of());
  }

  private void saveProgress(long position) {
    beforeSaving.run();
    progress = position;
  }

  private void handle(long position) {
    var happening = during.remove(position);
    if (happening != null) {
      happening.run();
    }
    runs.add(position);
    if (failures.merge(position, -1, Integer::sum) >= 0) {
      throw new IllegalStateException();
    }
  }

  /** Runs what is due after a second. */
  private void retry() throws InterruptedException {
    timing.advance(SECOND);
    assertTrue(worker.round());
  }

  private void assertNothingToRetry() {
    timing.advance(SECOND);
    try {
      assertFalse(worker.round());
    } catch (InterruptedException e) {
      throw new AssertionError(e);
    }
  }

  private OperatorStore.HeldKey onlyKey() {
    var keys = memory.list("payments", "transfers", false, null, 10);
    assertEquals(1, keys.size());
    return keys.get(0);
  }

  private static void crash() {
    throw new Crash();
  }

  private static void refuse() {
    throw new IllegalStateException();
  }

  private static final class Crash extends Error {
    private static final long serialVersionUID = 1L;
  }
}
