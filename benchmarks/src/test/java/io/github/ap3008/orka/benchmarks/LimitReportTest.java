package io.github.ap3008.orka.benchmarks;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.HdrHistogram.Histogram;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The report of B5. In every test, B-growing has a healthy p99 of 3 s and B-fixed one of 2 s, so E
 * helps if it stays below 2 s.
 */
class LimitReportTest {

  @TempDir private Path folder;
  private int runs;

  @Test
  void namesTheNumberFromWhichOrkaNoLongerHelps() throws Exception {
    runsWith(1, 100);
    runsWith(10, 1_999);
    runsWith(100, 2_000);
    runsWith(1_000, 9_000);

    var sentence = sentence();
    assertTrue(
        sentence.startsWith(
            "**From 100 failing customers of 10,000 on, ORKA no longer helped; this is only true for"
                + " failing customers from rank 100 by traffic on, because the busiest customer alone"
                + " already [reaches ORKA’s hold limit]("),
        sentence);
    assertTrue(sentence.contains("https://github.com/AP3008/ORKA/actions/runs/52919009341"));
  }

  @Test
  void saysThatThePointWasNotReached() throws Exception {
    runsWith(1, 100);
    runsWith(1_000, 1_999);

    assertTrue(
        sentence()
            .startsWith(
                "**ORKA helped with every number of failing customers up to 1,000 of 10,000, so the"
                    + " point where it no longer helps wasn’t reached; this is only true for"
                    + " failing customers from rank 100"));
  }

  /** The first number counts, even if a later one looks better again. */
  @Test
  void saysWhenOrkaHelpsAgainWithMoreFailingCustomers() throws Exception {
    runsWith(1, 100);
    runsWith(10, 2_500);
    runsWith(100, 1_000);
    runsWith(1_000, 9_000);

    assertTrue(
        sentence()
            .startsWith(
                "**From 10 failing customers of 10,000 on, ORKA no longer helped, although it did"
                    + " again at 100;"));
  }

  /** C drops events and D runs them out of order, so their low delays aren't the measure. */
  @Test
  void comparesOnlyWithTheSetupsThatKeepEveryEventInOrder() throws Exception {
    runsWith(1, 1_500);

    var report = report();
    assertTrue(report.contains("ORKA helped with every number"), report);
    assertTrue(
        report.contains(
            "| 1 | 10% | 1500 [1500–1500] | 2000 (B-fixed) | 1500 [1500–1500] | 2000 | yes |"),
        report);
    assertTrue(report.contains("| C | 50 [50–50] | 50 [50–50] |"), report);
    assertTrue(report.contains("| D | 50 [50–50] | 50 [50–50] |"), report);
  }

  /** Both are shown as 2000, but 1 µs decides. */
  @Test
  void decidesOnTheUnroundedNumbers() throws Exception {
    others(1);
    write(Setup.E, 1, group(1_999_999), null);

    assertTrue(
        report()
            .contains(
                "| 1 | 10% | 2000 [2000–2000] | 2000 (B-fixed) | 2000 [2000–2000] | 2000 | yes |"));
  }

  /** Events that never finished have no delay, which must not make E look fast. */
  @Test
  void unfinishedHealthyEventsCountAsTheSlowest() throws Exception {
    others(1);
    write(Setup.E, 1, unfinished(10), null);

    var report = report();
    assertTrue(report.contains("**From 1 failing customer of 10,000 on, ORKA no longer"), report);
    assertTrue(
        report.contains(
            "| 1 | 10% | not finished [not finished–not finished] | 2000 (B-fixed) | 1 [1–1] | 2000 | no |"),
        report);
  }

  /** Half of the events that finished were fast, but less than half of all. */
  @Test
  void unfinishedHealthyEventsCountInTheMedianToo() throws Exception {
    others(1);
    write(Setup.E, 1, unfinished(500), null);

    var report = report();
    assertTrue(
        report.contains(
            "| 2000 (B-fixed) | not finished [not finished–not finished] | 2000 | no |"),
        report);
    assertFalse(report.contains("but the median"), report);
  }

  /**
   * As with slow failures in the trial: "helps" alone would hide that most customers wait longer.
   */
  @Test
  void saysWhenOnlyTheP99IsBetter() throws Exception {
    runsWith(1, 100);
    others(1_000);
    write(Setup.B_FIXED, 10, group(500_000, 2_000_000), null);
    write(Setup.B_GROWING, 10, group(700_000, 3_000_000), null);
    write(Setup.C, 10, group(50_000), null);
    write(Setup.D, 10, group(50_000), null);
    write(Setup.E, 10, group(900_000, 1_990_000), null);
    write(Setup.E, 1_000, group(100_000), null);

    assertTrue(
        sentence()
            .startsWith(
                "**ORKA helped with every number of failing customers up to 1,000 of 10,000, so the"
                    + " point where it no longer helps wasn’t reached; but at 10, only the p99 is"
                    + " better with ORKA (1990 ms against 2000 ms with B-fixed), and the median is"
                    + " worse (900 ms against 500 ms); this is only true for failing customers"));
  }

  /** Ranges that overlap don't establish a difference, here as in the rest of the report. */
  @Test
  void ignoresMediansWhoseRangesOverlap() throws Exception {
    for (long p50 : new long[] {4_800, 4_900}) {
      write(Setup.B_GROWING, 1, group(p50, 3_000_000), null);
      write(Setup.B_FIXED, 1, group(p50, 2_000_000), null);
      write(Setup.C, 1, group(50_000), null);
      write(Setup.D, 1, group(50_000), null);
      write(Setup.E, 1, group(p50 + 50, 8_000), null);
    }

    assertFalse(sentence().contains("; but at"));
  }

  /** As with instant failures in the trial. */
  @Test
  void saysWhenOnlyTheMedianIsBetter() throws Exception {
    runsWith(1, 100);
    others(1_000);
    write(Setup.E, 1_000, group(60_000, 2_500_000), null);

    assertTrue(
        sentence()
            .startsWith(
                "**From 1,000 failing customers of 10,000 on, ORKA no longer helped; but at 1,000,"
                    + " only the median is better with ORKA (60 ms against 2000 ms with B-fixed), and"
                    + " the p99 is worse (2500 ms against 2000 ms); this is only true for failing"
                    + " customers"));
  }

  /** If nobody finished, ORKA isn't worse. Nobody knows. */
  @Test
  void isUndecidedIfNoSetupFinished() throws Exception {
    runsWith(1, 100);
    for (var setup : LimitRuns.SETUPS) {
      write(setup, 1_000, unfinished(100), null);
    }

    var report = report();
    assertTrue(
        report.contains(
            "up to 1 of 10,000, so the point where it no longer helps wasn’t reached, and it can’t be"
                + " said for 1,000, where"),
        report);
    assertTrue(report.contains("| can’t be said |"), report);
  }

  @Test
  void countsHowOftenOrkaReachedItsLimit() throws Exception {
    others(1);
    others(1);
    write(Setup.E, 1, group(100_000), new FallbackLog.Summary(0, 0, 0));
    write(Setup.E, 1, group(100_000), new FallbackLog.Summary(7, 2, 1));

    assertTrue(
        report()
            .contains(
                "E reached its hold limit of 10,000 in 1 of 2 runs. Times a partition stopped there,"
                    + " by run: 0, 7 (on 0, 2 of 12 partitions). Stops for another reason: 1."));
  }

  @Test
  void refusesRunsThatCannotBeCompared() throws Exception {
    others(1);
    assertThrows(IllegalArgumentException.class, this::report);
    write(Setup.E, 1, group(1_000), null);
    write(Setup.E, 1, group(1_000), null);
    assertThrows(IllegalArgumentException.class, this::report);
  }

  @Test
  void refusesARunThatNeverFailed() throws Exception {
    runsWith(1, 100);
    var file = Benchmark.resultFiles(folder).getFirst();
    var json = Result.JSON.readTree(file);
    ((tools.jackson.databind.node.ObjectNode) json.at("/outcome/failing/counts"))
        .put("failedRuns", 0);
    Result.JSON.writeValue(file, json);

    assertThrows(IllegalArgumentException.class, this::report);
  }

  private String report() throws Exception {
    LimitReport.write(folder);
    return Files.readString(folder.resolve("report.md"));
  }

  private String sentence() throws Exception {
    return report().lines().filter(line -> line.startsWith("**")).findFirst().orElseThrow();
  }

  private void runsWith(int failingCustomers, int healthyP99MillisOfE) throws Exception {
    others(failingCustomers);
    write(Setup.E, failingCustomers, group(1_000L * healthyP99MillisOfE), null);
  }

  private void others(int failingCustomers) throws Exception {
    write(Setup.B_GROWING, failingCustomers, group(3_000_000), null);
    write(Setup.B_FIXED, failingCustomers, group(2_000_000), null);
    write(Setup.C, failingCustomers, group(50_000), null);
    write(Setup.D, failingCustomers, group(50_000), null);
  }

  private static Group group(long micros) {
    return group(micros, micros);
  }

  private static Group group(long p50Micros, long p99Micros) {
    return new Group(
        new Counts(900, 900, 0, 0, 0, 0, 0), new Delays(p50Micros, p99Micros, p99Micros, "unused"));
  }

  /** Every event that finished took 1 ms. */
  private static Group unfinished(int events) {
    var delays = new Histogram(3);
    delays.recordValueWithCount(1_000, 900 - events);
    return new Group(new Counts(900, 900 - events, 0, events, 0, 0, 0), Delays.of(delays));
  }

  private void write(
      Setup setup, int failingCustomers, Group healthy, FallbackLog.Summary fallbacks)
      throws Exception {
    var none = new Counts(0, 0, 0, 0, 0, 0, 0);
    var failing = new Group(new Counts(100, 100, 0, 0, 0, 0, 5), healthy.delayMicros());
    var holds =
        setup == Setup.E
            ? new HoldSamples.Summary(
                10_000,
                0,
                0,
                0,
                0,
                fallbacks == null ? new FallbackLog.Summary(0, 0, 0) : fallbacks,
                null)
            : null;
    var changes =
        Map.of(
            "failingCustomers", "" + failingCustomers,
            "firstFailingCustomer", "100",
            "eventsPerSecond", "100");
    new Result(
            "trial",
            setup,
            Instant.ofEpochSecond(++runs),
            new Commit("abc", false),
            new Machine("cpu", 2, 100, "os", "arch", 50, List.of()),
            null,
            Settings.of("trial").with(changes),
            new HalfOfMaximum("a.json", 200, 100),
            Map.of(),
            Map.of(),
            new Outcome(null, 0, false, none, healthy, failing, holds, null, null),
            null,
            null)
        .write(folder);
  }

  @Test
  void isATrialAndSaysWhatASlowFailureCosts() throws Exception {
    runsWith(1, 100);

    var report = report();
    assertTrue(report.contains("trial run on a shared machine, not a headline result"), report);
    assertTrue(report.contains("instant failures"), report);
    assertTrue(report.contains("at least one failed run on the consumer thread"), report);
    assertFalse(report.contains("1 rounds"), report);
  }
}
