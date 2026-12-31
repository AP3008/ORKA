package io.github.ap3008.orka.benchmarks;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.demo.HandlerRun;
import io.github.ap3008.orka.demo.PaymentEvent;
import io.github.ap3008.orka.demo.Traffic;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.HdrHistogram.Histogram;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** What the runner measures, without Kafka and on a clock that only the test moves. */
class MeasurementTest {

  private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");

  private final Measurement measurement = new Measurement(Set.of("sam"));
  private Instant now = START;

  @BeforeEach
  void measureFromTheStart() {
    measurement.measureFrom(START);
  }

  /**
   * Ten events, one every 100 ms, and the consumer stalls for 1 s at the first. That holds up the
   * generator too, so it really sends the other nine after the stall. Measured from then, they
   * would have no delay at all.
   */
  @Test
  void stallOfTheConsumerIsInTheDelayOfTheEventsScheduledDuringIt() throws Exception {
    Schedule.send(
        new Traffic(5, 10, Duration.ofSeconds(1), 1),
        START,
        () -> now,
        this::sleep,
        measurement,
        (event, scheduled) -> {
          if (scheduled.equals(START)) {
            sleep(Duration.ofSeconds(1));
          }
          finish(event, scheduled, now, true);
          return CompletableFuture.completedFuture(null);
        });

    var delay = measurement.outcome(false).healthy().delayMicros();
    assertMillis(500, delay.p50());
    assertMillis(1_000, delay.p99());
    assertMillis(1_000, delay.maximum());
    assertMillis(900, measurement.outcome(false).generatorBehindMicros().maximum());
  }

  @Test
  void warmUpEventsAreCountedButNotInTheHistogram() throws Exception {
    handle(event("alex", 1), START.minusNanos(1), Duration.ofMinutes(1));
    handle(event("priya", 2), START, Duration.ofMillis(5));

    var outcome = measurement.outcome(false);
    assertEquals(new Counts(1, 1, 0, 0, 0, 0, 0), outcome.warmUp());
    assertEquals(new Counts(1, 1, 0, 0, 0, 0, 0), outcome.healthy().counts());
    assertEquals(1, decode(outcome.healthy()).getTotalCount());
    assertMillis(5, outcome.healthy().delayMicros().maximum());
  }

  @Test
  void failingAndHealthyCustomersAreMeasuredSeparately() throws Exception {
    handle(event("priya", 1), START, Duration.ofMillis(5));
    handle(event("sam", 1), START, Duration.ofSeconds(60));

    var outcome = measurement.outcome(false);
    assertMillis(5, outcome.healthy().delayMicros().maximum());
    assertMillis(60_000, outcome.failing().delayMicros().maximum());
  }

  @Test
  void delayEndsWithTheFirstRunThatSucceeds() throws Exception {
    var event = event("sam", 1);
    measurement.sent(event, START, START);
    finish(event, START, START.plusMillis(10), false);
    finish(event, START, START.plusMillis(1_000), true);
    finish(event, START, START.plusMillis(9_000), true);

    var failing = measurement.outcome(false).failing();
    assertEquals(new Counts(1, 1, 0, 0, 1, 0, 1), failing.counts());
    assertEquals(1, decode(failing).getTotalCount());
    assertMillis(1_000, failing.delayMicros().maximum());
  }

  @Test
  void eventsThatNeverSucceedAreUnfinished() {
    measurement.sent(event("sam", 1), START, START);
    measurement.sent(event("sam", 2), START, START);
    finish(event("sam", 1), START, START.plusMillis(10), false);

    var outcome = measurement.outcome(true);
    assertEquals(2, measurement.unfinished());
    assertEquals(new Counts(2, 0, 0, 2, 0, 0, 1), outcome.failing().counts());
    assertNull(outcome.failing().delayMicros().p99());
  }

  /** G1. Without giving up, the runner knows that Kafka's progress is past these events. */
  @Test
  void eventsThatNeverSucceedAreDroppedIfTheRunnerDidNotGiveUp() {
    measurement.sent(event("sam", 1), START, START);
    measurement.sent(event("sam", 2), START, START);
    finish(event("sam", 1), START, START.plusMillis(10), false);
    finish(event("sam", 2), START, START.plusMillis(20), true);

    var outcome = measurement.outcome(false);
    assertEquals(new Counts(2, 1, 1, 0, 0, 0, 1), outcome.failing().counts());
  }

  /** G2. Events 2 and 3 run while event 1 is unfinished, and event 4 runs after it. */
  @Test
  void eventsThatRunBeforeAnEarlierOneSucceedsAreOutOfOrder() {
    finish(event("sam", 1), START, START.plusMillis(10), false);
    finish(event("sam", 2), START, START.plusMillis(20), false);
    finish(event("sam", 3), START, START.plusMillis(30), true);
    finish(event("priya", 2), START, START.plusMillis(35), true);
    finish(event("sam", 2), START, START.plusMillis(40), true);
    finish(event("sam", 1), START, START.plusMillis(50), true);
    finish(event("sam", 4), START, START.plusMillis(60), true);
    finish(event("sam", 1), START, START.plusMillis(70), true);

    var outcome = measurement.outcome(false);
    assertEquals(2, outcome.failing().counts().outOfOrder());
    assertEquals(0, outcome.healthy().counts().outOfOrder());
  }

  /** G2. Event 2 starts before event 1 succeeds and ends after it, and event 3 starts later. */
  @Test
  void eventThatStartsBeforeAnEarlierOneSucceedsIsOutOfOrder() {
    finish(event("sam", 1), START, START.plusMillis(10), false);
    finish(event("sam", 1), START, START.plusMillis(50), true);
    run(event("sam", 2), START, START.plusMillis(20), START.plusMillis(60), false);
    run(event("sam", 3), START, START.plusMillis(60), START.plusMillis(70), true);

    assertEquals(1, measurement.outcome(false).failing().counts().outOfOrder());
  }

  @Test
  void outOfOrderEventsOfTheWarmUpAreCountedApart() {
    var warmUp = START.minusSeconds(1);
    for (var number : List.of(1, 2)) {
      measurement.sent(event("sam", number), warmUp, warmUp);
    }
    measurement.sent(event("sam", 3), START, START);
    finish(event("sam", 2), warmUp, START.plusMillis(10), true);
    finish(event("sam", 3), START, START.plusMillis(20), true);
    finish(event("sam", 1), warmUp, START.plusMillis(30), true);

    var outcome = measurement.outcome(false);
    assertEquals(1, outcome.warmUp().outOfOrder());
    assertEquals(1, outcome.failing().counts().outOfOrder());
  }

  @Test
  void noDelayIsTooLongForTheHistogram() throws Exception {
    handle(event("priya", 1), START, Duration.ofDays(365));

    assertMillis(
        Duration.ofDays(365).toMillis(), measurement.outcome(false).healthy().delayMicros().p50());
  }

  /** G1. A handled offset and a held offset beyond progress must not hide a lost one. */
  @Test
  void accountsForEachUnfinishedOffsetOnlyOnce() {
    var partition = new TopicPartition("payments", 0);
    var positions = new HoldSamples();
    positions.handled(0, 0);
    positions.handled(0, 0);
    positions.handled(0, 4);
    positions.observe(1);
    var check =
        positions.reconcile(
            3, Map.of(partition, 3L), Map.of(partition, 6L), Map.of(0, Set.of(2, 3)), 5);
    assertEquals(2, check.peakHeld());
    assertEquals(2, check.held());
    assertEquals(1, check.pending());
    assertEquals(2, check.lost());
  }

  @Test
  void failedSendsAreCounted() throws Exception {
    Schedule.send(
        new Traffic(5, 2, Duration.ofSeconds(1), 1),
        START,
        () -> now,
        this::sleep,
        measurement,
        (event, scheduled) -> {
          if (scheduled.equals(START)) {
            throw new IllegalStateException("no Kafka");
          }
          return CompletableFuture.failedFuture(new IllegalStateException("no Kafka"));
        });

    assertEquals(2, measurement.outcome(true).failedSends());
    assertEquals(2, measurement.unfinished());
  }

  @Test
  void sameSeedSendsTheSameEventsAtTheSameTimes() throws Exception {
    var first = sent(1);

    assertEquals(500, first.size());
    assertEquals(first, sent(1));
    assertNotEquals(first, sent(2));
  }

  /**
   * Ten events, two of them warm-up. Partition 0 gets its last event handled 3 s after the warm-up
   * ended, and what follows belongs to partition 1 alone, so it doesn't count.
   */
  @Test
  void throughputIsMeasuredUntilTheFirstPartitionIsEmpty() {
    var settings = Settings.of("smoke");
    var backlog = new Backlog(Map.of(0, 3L, 1, 7L), settings);
    var partitions = List.of(0, 1, 1, 0, 1, 0, 1, 1, 1, 1);
    for (int i = 0; i < partitions.size(); i++) {
      assertEquals(i <= 5, backlog.summary() == null);
      backlog.handled(partitions.get(i), Duration.ofMillis(750L * i).toNanos());
    }

    var summary = backlog.summary();
    assertEquals(new Backlog.Summary(10, 4, 3_000, 800), summary);
    assertEquals(4 / 3.0, summary.eventsPerSecond(), 0.001);
    assertFalse(summary.tooShort());
  }

  /** Skewed keys can empty a partition before or soon after the warm-up is over. */
  @Test
  void aWindowThatIsTooShortIsMarked() {
    var early = new Backlog(Map.of(0, 1L, 1, 9L), Settings.of("smoke"));
    early.handled(0, 0);
    assertTrue(early.summary().tooShort());

    assertTrue(new Backlog.Summary(10, 4, 799, 800).tooShort());
    assertFalse(new Backlog.Summary(10, 4, 800, 800).tooShort());
  }

  /** The app may allocate on threads that end before the measurement does. */
  @Test
  void allocationIncludesThreadsThatEndedButNotTheGenerator() throws Exception {
    var meter = new Usage.Meter();
    meter.start();
    var ofGenerator = new byte[50_000_000];
    var thread = new Thread(() -> sink = new byte[20_000_000]);
    thread.start();
    thread.join();
    var usage = meter.stop(ofGenerator.length);

    assertTrue(usage.generatorAllocatedBytes() >= 50_000_000);
    assertTrue(usage.appAllocatedBytes() >= 20_000_000, usage.toString());
    assertTrue(usage.appAllocatedBytes() < 50_000_000, usage.toString());
    assertTrue(usage.heapAfterGcBytes() > 0);
  }

  private static volatile byte[] sink;

  private List<String> sent(long seed) throws Exception {
    var sent = new ArrayList<String>();
    now = START;
    Schedule.send(
        new Traffic(100, 100, Duration.ofSeconds(5), seed),
        START,
        () -> now,
        this::sleep,
        measurement,
        (event, scheduled) -> {
          sent.add(scheduled + " " + event);
          return CompletableFuture.completedFuture(null);
        });
    return sent;
  }

  private void sleep(Duration wait) {
    now = wait.isNegative() ? now : now.plus(wait);
  }

  private void handle(PaymentEvent event, Instant scheduled, Duration delay) {
    measurement.sent(event, scheduled, scheduled);
    finish(event, scheduled, scheduled.plus(delay), true);
  }

  private void finish(PaymentEvent event, Instant scheduled, Instant finish, boolean succeeded) {
    run(event, scheduled, finish, finish, succeeded);
  }

  private void run(
      PaymentEvent event, Instant scheduled, Instant start, Instant finish, boolean succeeded) {
    measurement.add(
        new HandlerRun(
            event.customer(),
            event.sequenceNumber(),
            "payments",
            0,
            0,
            "test",
            scheduled,
            start,
            finish,
            succeeded));
  }

  private static PaymentEvent event(String customer, long number) {
    return new PaymentEvent(new UUID(0, number), customer, BigDecimal.TEN, number);
  }

  /** A report has to be able to do this, to add up several runs. */
  private static Histogram decode(Group group) throws Exception {
    var bytes = Base64.getDecoder().decode(group.delayMicros().histogram());
    return Histogram.decodeFromCompressedByteBuffer(ByteBuffer.wrap(bytes), 0);
  }

  /** The histogram keeps three digits. */
  private static void assertMillis(long expected, long actualMicros) {
    assertEquals(expected * 1_000.0, (double) actualMicros, (double) expected);
  }
}
