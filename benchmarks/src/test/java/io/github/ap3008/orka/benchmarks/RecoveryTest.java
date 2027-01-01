package io.github.ap3008.orka.benchmarks;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** How B4 finds the start and the end of a recovery, on a clock that only the test moves. */
class RecoveryTest {

  private static final Instant FAILURE_START = Instant.parse("2026-01-01T00:00:00Z");

  private final List<Instant> handlerWorksAgain = new ArrayList<>();
  private final HoldSamples samples = new HoldSamples();
  private Instant now = FAILURE_START;
  private long heldEvents;
  private int heldKeys;

  private final Recovery recovery =
      new Recovery(
          1_000,
          FAILURE_START,
          FAILURE_START.plusSeconds(60),
          () -> now,
          new Recovery.Holds() {
            @Override
            public long events() {
              return heldEvents;
            }

            @Override
            public Recovery.Keys keys() {
              return new Recovery.Keys(heldKeys, 7_500);
            }
          },
          () -> handlerWorksAgain.add(now));

  @Test
  void runsFromTheWorkingHandlerToTheLastLiftedHold() throws Exception {
    samples.watch(recovery);
    lookAt(9_000, 999, 1);
    assertFalse(recovery.started());
    assertTrue(handlerWorksAgain.isEmpty());

    lookAt(10_000, 1_003, 1);
    assertEquals(List.of(now), handlerWorksAgain);
    assertTrue(recovery.started());

    lookAt(29_980, 0, 1);
    assertFalse(recovery.cleared());
    lookAt(30_000, 0, 0);
    assertTrue(recovery.cleared());
    lookAt(40_000, 0, 0);

    retry(1_050);
    assertEquals(
        new Recovery.Summary(1_000, 1_003, 1, 47, 10_000, 7_500, 20_000L, 20L, false),
        samples.reconcile(50_000, Map.of(), Map.of(), Map.of(), 0).recovery());
  }

  /** Without the other customers' traffic, a recovery would look faster than it is. */
  @Test
  void saysWhenTheTrafficEndedFirst() {
    lookAt(10_000, 1_000, 1);
    lookAt(61_000, 0, 0);

    assertTrue(recovery.summary(1_000).trafficEndedFirst());
  }

  @Test
  void aHoldThatWasNeverLiftedHasNoTime() {
    assertNull(recovery.summary(0));
    lookAt(10_000, 1_000, 1);
    lookAt(600_000, 5_000, 1);

    var summary = recovery.summary(7_000);
    assertNull(summary.recoveryMillis());
    assertNull(summary.precisionMillis());
    assertEquals(6_000, summary.joinedLater());
  }

  private void lookAt(long millis, long events, int keys) {
    now = FAILURE_START.plus(Duration.ofMillis(millis));
    heldEvents = events;
    heldKeys = keys;
    recovery.look();
  }

  /** Only what runs on a worker was held. The consumer's events weren't. */
  private void retry(int events) throws InterruptedException {
    samples.handled(0, events);
    var worker =
        new Thread(
            () -> {
              for (int i = 0; i < events; i++) samples.handled(0, i);
            },
            "orka-org.springframework.kafka.KafkaListenerEndpointContainer#0-worker-1");
    worker.start();
    worker.join();
  }
}
