package io.github.ap3008.orka.benchmarks;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.demo.Kill;
import io.github.ap3008.orka.demo.RandomKills.Outcome;
import io.github.ap3008.orka.demo.Traffic;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The report of B6, from files written by hand. */
class KillReportTest {

  private static final Instant START = Instant.ofEpochSecond(1_000);

  @TempDir private Path folder;
  private String commit = "abc";
  private String consumerThreads = "3";

  /** Three kills: 2 runs cut, 1 of them after its effect, and 6, 9.25 and 7 s without traffic. */
  @Test
  void showsEveryMeasureOfBothSetups() throws Exception {
    write(Setup.E, new Outcome(true, 1_200, 0, 0, 0, 31, 2, 1_200, 30, kills()));
    write(Setup.D, new Outcome(true, 1_210, 1, 345, 120, 28, null, 1_209, 30, kills()));

    var report = report();
    assertContains(report, "| E | 1,200 | **0** | **0** | **0** | 31 | 1 | 2 |");
    assertContains(report, "| D | 1,210 | **1** | **345** | **120** | 28 | 1 | not measured |");
    assertContains(report, "| E | 3 | 1 | 2 | 1 | 7 | 9.3 |");
    assertContains(report, "ORKA (E) lost 0 of 1,200 events, ran 0 out of order and left 0 gaps");
    assertContains(report, "trial run on a shared machine, not a headline result");
    assertContains(report, "session timeout is 6 s here and 45 s by default");
  }

  /** The second kill needs 9.25 s, but the third comes 8 s after it. */
  @Test
  void saysHowOftenTheNextKillCameFirst() throws Exception {
    writeBoth();

    assertContains(report(), "After 1 of E’s kills and 1 of D’s, the next kill came");
  }

  /** ORKA promises at least once, and a reader must never find more than that. */
  @Test
  void neverPromisesExactlyOnce() throws Exception {
    writeBoth();

    var report = report();
    assertFalse(
        Pattern.compile("exactly\\W*once", Pattern.CASE_INSENSITIVE).matcher(report).find(),
        report);
    assertContains(report, "at least once");
  }

  /** A bad result must be shown, not refused. */
  @Test
  void showsWhatOrkaLost() throws Exception {
    write(Setup.E, new Outcome(true, 1_200, 3, 4, 5, 0, 0, 1_197, 30, kills()));
    write(Setup.D, new Outcome(true, 1_210, 0, 0, 0, 0, null, 1_210, 30, kills()));

    assertContains(report(), "ORKA (E) lost 3 of 1,200 events, ran 4 out of order and left 5 gaps");
  }

  @Test
  void showsWhenTrafficNeverCameBack() throws Exception {
    var kills = List.of(new Kill("app-1", START, 0, 0, null));
    write(Setup.E, new Outcome(true, 10, 0, 0, 0, 0, 0, 10, 30, kills));
    write(Setup.D, new Outcome(true, 10, 0, 0, 0, 0, null, 10, 30, kills));

    assertContains(report(), "| E | 1 | 0 | 0 | 0 | not finished | not finished |");
  }

  @Test
  void refusesRunsThatDoNotBelongTogether() throws Exception {
    write(Setup.E, new Outcome(true, 10, 0, 0, 0, 0, 0, 10, 30, kills()));
    assertThrows(IllegalArgumentException.class, this::report);

    commit = "def";
    write(Setup.D, new Outcome(true, 10, 0, 0, 0, 0, null, 10, 30, kills()));
    assertThrows(IllegalArgumentException.class, this::report);
  }

  /** Its unfinished events would pass as lost. */
  @Test
  void refusesARunThatNeverFinished() throws Exception {
    write(Setup.E, new Outcome(true, 10, 0, 0, 0, 0, 0, 10, 30, kills()));
    write(Setup.D, new Outcome(false, 10, 1, 0, 0, 0, null, 9, 30, kills()));

    assertThrows(IllegalArgumentException.class, this::report);
  }

  /** Otherwise D could look worse than it is. */
  @Test
  void refusesRunsWithDifferentSettings() throws Exception {
    write(Setup.E, new Outcome(true, 10, 0, 0, 0, 0, 0, 10, 30, kills()));
    consumerThreads = "1";
    write(Setup.D, new Outcome(true, 10, 0, 0, 0, 0, null, 10, 30, kills()));

    assertThrows(IllegalArgumentException.class, this::report);
  }

  private static List<Kill> kills() {
    return List.of(
        new Kill("app-1", START, 2, 1, 6_000L),
        new Kill("app-3", START.plusSeconds(10), 0, 0, 9_250L),
        new Kill("app-2", START.plusSeconds(18), 0, 0, 7_000L));
  }

  private static void assertContains(String report, String text) {
    assertTrue(report.contains(text), report);
  }

  private String report() throws Exception {
    KillReport.write(folder);
    return Files.readString(folder.resolve("report.md"));
  }

  private void writeBoth() throws Exception {
    write(Setup.E, new Outcome(true, 1_200, 0, 0, 0, 31, 0, 1_200, 30, kills()));
    write(Setup.D, new Outcome(true, 1_210, 0, 345, 120, 28, null, 1_210, 30, kills()));
  }

  private void write(Setup setup, Outcome outcome) throws Exception {
    new KillResult(
            "trial",
            setup,
            START,
            new Commit(commit, false),
            new Machine("cpu", 2, 100, "os", "arch", 50, List.of()),
            null,
            new Traffic(50, 20, Duration.ofHours(2), 1),
            10,
            5_000,
            Map.of(
                "spring.kafka.consumer.properties[session.timeout.ms]", "6000",
                "spring.kafka.listener.concurrency", consumerThreads,
                "kills.work-millis", "20",
                "demo.partitions", "6",
                "demo.setup", setup.demoSetup),
            Map.of(),
            outcome)
        .write(folder);
  }
}
