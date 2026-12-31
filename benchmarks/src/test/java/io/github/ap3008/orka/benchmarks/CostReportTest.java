package io.github.ap3008.orka.benchmarks;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.benchmarks.EventCost.Kind;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** The report of B3. In every test, A handles 10,000 events per second while catching up. */
class CostReportTest {

  @TempDir private Path folder;
  private int runs;
  private int generatorMicros = 1_000;

  /** The limits of the ticket: at most 3% is the goal, 10% or more means stop. */
  @ParameterizedTest
  @CsvSource({
    "9710, Goal met, 2.9%",
    "9500, Above goal, 5%",
    "9000, Stop and rethink, 10%",
    "9700, Goal met, 3%",
    "9699, Above goal, 3.01%",
    "9004, Above goal, 9.96%",
    "9001, Above goal, 9.99%",
    "8500, Stop and rethink, 15%",
    "10120, Goal met, -1.2%",
  })
  void firstLineHasTheVerdictAndANumberThatAgrees(int ofE, String verdict, String lost)
      throws Exception {
    catchUp(10_000, ofE);
    others();

    var line = report().lines().findFirst().orElseThrow();
    assertTrue(line.startsWith("# " + verdict + ": ORKA lost " + lost + " of the thr"), line);
    assertTrue(line.contains("trial run on a shared machine, not a headline result"), line);
  }

  @Test
  void showsEveryPairAndSaysWhenTheyDisagree() throws Exception {
    catchUp(10_000, 9_900);
    catchUp(10_000, 8_900);
    catchUp(10_000, 9_800);
    others();

    var report = report();
    assertTrue(report.contains("| 1 | 1% |\n| 2 | 11% |\n| 3 | 2% |\n"), report);
    assertTrue(report.contains("**2%** [1% to 11%]"), report);
    assertTrue(report.contains("further apart than the difference"), report);
    assertTrue(report.contains("from “Goal met” to “Stop and rethink”"), report);
    assertTrue(report.contains("Never compare it with A’s maximum"), report);
  }

  @Test
  void pairsThatAgreeGetNoWarning() throws Exception {
    catchUp(10_000, 9_510);
    catchUp(10_000, 9_490);
    others();

    var report = report();
    assertFalse(report.contains("further apart"), report);
    assertFalse(report.contains("don't agree"), report);
  }

  @Test
  void showsDelaysCpuMemoryAndTheCostOfHeldEvents() throws Exception {
    catchUp(10_000, 9_900);
    others();

    var report = report();
    assertTrue(report.contains("| p50 delay (ms) | 2 [2–2] | 3 [3–3] | 50 [50 to 50] |"), report);
    assertTrue(report.contains("| p99 delay (ms) | 4 [4–4] | 6 [6–6] | 50 [50 to 50] |"), report);
    assertTrue(
        report.contains("app (µs) | 200 [200–200] | 220 [220–220] | 10 [10 to 10] |"), report);
    assertTrue(report.contains("app (bytes) | 4000 [4000–4000] | 5000 [5000–5000] | 25 "), report);
    assertTrue(
        report.contains("full GC (MiB) | 10 [10–10] | 12 [12–12] | 20 [20 to 20] |"), report);
    assertTrue(report.contains("| Healthy | 1 | 1 | 0 | 0 | 1 [1–1] | – |"), report);
    assertTrue(
        report.contains("| Failed, opens a hold | 2 | 2 | 1 to 3 | 9 | 5.5 [5–6] | 4.50 |"),
        report);
  }

  @Test
  void refusesRunsThatCannotBeCompared() throws Exception {
    others();
    assertThrows(IllegalArgumentException.class, this::report);

    write(Setup.A, new Backlog.Summary(100_000, 10_000, 1_000, 2_000), 2, null);
    write(Setup.E, new Backlog.Summary(100_000, 10_000, 1_000, 2_000), 2, null);
    var tooShort = assertThrows(IllegalArgumentException.class, this::report);
    assertTrue(tooShort.getMessage().contains("too short"));
  }

  /** The generator would take CPU time from the setup, and more from the slower one. */
  @Test
  void refusesABacklogRunWithABusyGenerator() throws Exception {
    generatorMicros = 3_000;
    catchUp(10_000, 9_900);
    others();

    var refusal = assertThrows(IllegalArgumentException.class, this::report);
    assertTrue(refusal.getMessage().contains("wasn't idle"));
  }

  @Test
  void refusesTwoRunsOfOneSetupBesideEachOther() throws Exception {
    catchUp(10_000, 9_900);
    others();
    write(Setup.A, null, 2, null);
    write(Setup.A, null, 2, null);

    assertThrows(IllegalArgumentException.class, this::report);
  }

  /** Values without rounding: 3% of these is the limit itself. */
  @Test
  void theVerdictUsesTheUnroundedNumber() {
    assertEquals(CostReport.Verdict.GOAL_MET, CostReport.Verdict.of(3.0));
    assertEquals(CostReport.Verdict.ABOVE_GOAL, CostReport.Verdict.of(3.0001));
    assertEquals("3.0001%", CostReport.percent(3.0001));
    assertEquals("9.9999%", CostReport.percent(9.9999));
  }

  private String report() throws Exception {
    CostReport.write(folder);
    return Files.readString(folder.resolve("report.md"));
  }

  private void catchUp(int ofA, int ofE) throws Exception {
    write(Setup.A, new Backlog.Summary(3_000_000, ofA * 30L, 30_000, 24_000), 2, null);
    write(Setup.E, new Backlog.Summary(3_000_000, ofE * 30L, 30_000, 24_000), 3, null);
  }

  /** One pair at the same load, where E costs more, and the costs per event. */
  private void others() throws Exception {
    write(Setup.A, null, 2, null);
    write(Setup.E, null, 3, null);
    write(
        Setup.E,
        null,
        0,
        List.of(
            new EventCost(Kind.HEALTHY, 1, 0, 0, 1_000),
            new EventCost(Kind.FAILED, 2, 9, 1, 5_000),
            new EventCost(Kind.FAILED, 2, 9, 3, 6_000),
            new EventCost(Kind.BEHIND, 2, 9, 1, 5_000),
            new EventCost(Kind.FAILED_NEAR_LIMIT, 2, 15, 2, 8_000),
            new EventCost(Kind.BEHIND_NEAR_LIMIT, 2, 15, 2, 8_000)));
  }

  private void write(Setup setup, Backlog.Summary backlog, long p50Millis, List<EventCost> costs)
      throws Exception {
    var none = new Counts(0, 0, 0, 0, 0, 0, 0);
    var noDelay = new Delays(null, null, null, "");
    var ofE = setup == Setup.E;
    var outcome =
        new Outcome(
            noDelay,
            0,
            false,
            none,
            new Group(
                new Counts(1_000, 1_000, 0, 0, 0, 0, 0),
                new Delays(1_000 * p50Millis, 2_000 * p50Millis, 3_000 * p50Millis, "")),
            new Group(none, noDelay),
            null,
            new Usage(
                1_000,
                ofE ? 220_000 : 200_000,
                generatorMicros,
                ofE ? 5_000_000 : 4_000_000,
                1_000_000,
                (ofE ? 12 : 10) * 1024 * 1024),
            backlog);
    new Result(
            "trial",
            setup,
            Instant.ofEpochSecond(++runs),
            new Commit("abc", false),
            new Machine("cpu", 2, 100, "os", "arch", 50, List.of()),
            null,
            Settings.of("trial").with(Map.of("failureSeconds", "0", "failingCustomers", "0")),
            new HalfOfMaximum("a.json", 200, 100),
            Map.of(),
            Map.of(),
            costs == null ? outcome : null,
            null,
            costs)
        .write(folder);
  }
}
