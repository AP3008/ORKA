package io.github.ap3008.orka.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import io.github.ap3008.orka.core.testing.OrderChecker.Event;
import io.github.ap3008.orka.demo.Kill.Death;
import io.github.ap3008.orka.demo.KillHistory.LoggedRun;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * What one kill did, by hand-written histories. App 1 dies in step 10, at second 100. Needs no
 * container.
 */
class KillTest {

  private static final Event DEPOSIT = new Event("sam", 1);
  private static final Death DEATH = new Death("app-1", step(10), second(100));

  private final List<LoggedRun> runs = new ArrayList<>();

  @Test
  void countsTheRunsItCutShortAndThoseWithTheirEffect() {
    cutShort("app-1", 7, false);
    cutShort("app-1", 8, true);
    cutShort("app-2", 9, true);
    finished("payments", 0, "app-1", false, 5, 99);

    var kill = kill();

    assertEquals(2, kill.runsCut());
    assertEquals(1, kill.runsCutAfterEffect());
  }

  /** The time is that of the partition that comes back last, and of its first finished run. */
  @Test
  void trafficFlowsAgainOnceEveryPartitionHasFinishedARun() {
    finished("payments", 0, "app-2", false, 11, 101);
    finished("payments", 1, "app-2", false, 12, 107);
    finished("payments", 1, "app-2", false, 13, 108);

    assertEquals(7_000, kill().millisUntilFlowing());
  }

  /** A run that began before the kill says nothing about what came after it. */
  @Test
  void aRunThatStartedBeforeTheKillDoesNotCount() {
    finished("payments", 0, "app-2", false, 9, 101);
    finished("payments", 0, "app-2", false, 11, 103);
    finished("payments", 1, "app-2", false, 12, 102);

    assertEquals(3_000, kill().millisUntilFlowing());
  }

  /** A worker needs no partition, and a retry topic isn't the one that the dead app owned. */
  @Test
  void retriesDoNotCount() {
    finished("payments", 0, "app-2", false, 11, 101);
    finished("payments", 1, "app-2", true, 12, 102);
    finished("payments-retry-1000", 1, "app-2", false, 13, 103);
    assertNull(kill().millisUntilFlowing());

    finished("payments", 1, "app-2", false, 14, 104);
    assertEquals(4_000, kill().millisUntilFlowing());
  }

  /** The next kill can come first. Its own cut runs are no sign of traffic. */
  @Test
  void aRunThatTheNextKillCutShortDoesNotCount() {
    finished("payments", 0, "app-2", false, 11, 101);
    cutShort("app-2", 12, true);

    assertNull(kill().millisUntilFlowing());
  }

  private Kill kill() {
    return Kill.of(DEATH, runs, "payments", 2);
  }

  private void finished(
      String topic, int partition, String app, boolean worker, int start, int finishSecond) {
    runs.add(
        new LoggedRun(
            DEPOSIT,
            topic,
            partition,
            app,
            worker,
            step(start),
            step(start + 1),
            second(finishSecond),
            true,
            true));
  }

  private void cutShort(String app, int start, boolean hadEffect) {
    runs.add(
        new LoggedRun(
            DEPOSIT, "payments", 1, app, false, step(start), step(20), null, hadEffect, false));
  }

  private static Instant step(int number) {
    return Instant.ofEpochMilli(number);
  }

  private static Instant second(int number) {
    return Instant.ofEpochSecond(number);
  }
}
