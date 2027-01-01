package io.github.ap3008.orka.benchmarks;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The report of B4. */
class RecoveryReportTest {

  @TempDir private Path folder;
  private int runs;
  private long outOfOrder;
  private FallbackLog.Summary fallbacks = new FallbackLog.Summary(0, 0, 0);

  @Test
  void showsTheMedianRecoveryOfEachShapeAndSize() throws Exception {
    write(1, 1_000, 1_003, 50, 9_000L, false);
    write(1, 1_000, 1_001, 40, 5_000L, false);
    write(1, 1_000, 1_002, 60, 7_500L, false);
    write(100, 1_000, 1_004, 5, 2_000L, false);
    write(100, 1_000, 1_004, 7, 2_250L, false);
    write(100, 1_000, 1_004, 6, 3_000L, false);

    var report = report();
    assertTrue(
        report.contains(
            "| 1 customer | 1,000 | 1002 [1001–1003] | 50 [40–60] | 16 [16–16] | 4.5 [4.5–4.5] | **7.5 [5–9]** |"),
        report);
    assertTrue(
        report.contains(
            "| 100 customers | 1,000 | 1004 [1004–1004] | 6 [5–7] | 16 [16–16] | 4.5 [4.5–4.5] | **2.3 [2–3]** |"),
        report);
    assertTrue(report.contains("`maxHeldPerPartition` is 50,000 here instead of 10,000"), report);
    assertTrue(report.contains("at most 25 ms too long"), report);
    assertTrue(report.contains("lost no event and ran none out of order"), report);
    assertTrue(report.contains("trial run on a shared machine, not a headline result"), report);
    assertFalse(report.contains("The traffic ended"), report);
  }

  /** A bad result must be shown, not refused. */
  @Test
  void showsARecoveryThatNeverEnded() throws Exception {
    write(1, 10_000, 10_002, 50_000, null, true);

    var report = report();
    assertTrue(report.contains("**not finished [not finished–not finished]**"), report);
    assertTrue(report.contains("The traffic ended before the last hold was lifted in 1 of 1 runs"));
  }

  /** Otherwise the fallback would pass as recovery. */
  @Test
  void saysWhenPartitionsStopped() throws Exception {
    write(1, 1_000, 1_000, 0, 1_000L, false);
    assertTrue(report().contains("- No partition stopped"));

    fallbacks = new FallbackLog.Summary(3, 1, 1);
    write(1, 1_000, 1_000, 0, 1_000L, false);
    assertTrue(report().contains("**Partitions stopped 4 times"));
  }

  @Test
  void saysWhenOrkaBrokeItsPromise() throws Exception {
    outOfOrder = 2;
    write(1, 1_000, 1_000, 0, 1_000L, false);

    assertTrue(report().contains("**E lost 0 events and ran 2 out of order.**"));
  }

  @Test
  void refusesShapesWithDifferentNumbersOfRuns() throws Exception {
    write(1, 1_000, 1_000, 0, 1_000L, false);
    write(1, 1_000, 1_000, 0, 1_000L, false);
    write(100, 1_000, 1_000, 0, 1_000L, false);

    assertThrows(IllegalArgumentException.class, this::report);
  }

  private String report() throws Exception {
    RecoveryReport.write(folder);
    return Files.readString(folder.resolve("report.md"));
  }

  private void write(
      int customers, int target, long held, long joined, Long recoveryMillis, boolean trafficEnded)
      throws Exception {
    var counts = new Counts(10, 10, 0, 0, 0, outOfOrder, 1);
    var group = new Group(counts, new Delays(1L, 1L, 1L, ""));
    var recovery =
        new Recovery.Summary(
            target,
            held,
            customers,
            joined,
            16_000,
            4_500,
            recoveryMillis,
            recoveryMillis == null ? null : 25L,
            trafficEnded);
    var holds = new HoldSamples.Summary(50_000, (int) held, 0, 0, 0, fallbacks, recovery);
    var none = new Counts(0, 0, 0, 0, 0, 0, 0);
    var healthy = new Group(new Counts(10, 10, 0, 0, 0, 0, 0), group.delayMicros());
    new Result(
            "trial",
            Setup.E,
            Instant.ofEpochSecond(++runs),
            new Commit("abc", false),
            new Machine("cpu", 2, 100, "os", "arch", 50, List.of()),
            null,
            Settings.of("trial")
                .with(
                    Map.of(
                        "failUntilHeld", "" + target,
                        "failingCustomers", "" + customers,
                        "eventsPerSecond", "100")),
            new HalfOfMaximum("a.json", 200, 100),
            Map.of(),
            Map.of(),
            new Outcome(null, 0, false, none, healthy, group, holds, null, null),
            null,
            null)
        .write(folder);
  }
}
