package io.github.ap3008.orka.benchmarks;

import io.github.ap3008.orka.demo.KillPlan;
import io.github.ap3008.orka.demo.RandomKills;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;

/** B6: what random kills do to the events of ORKA (E) and of Spring's retry topics (D). */
final class KillRuns {

  /** The same for both setups, and never chosen after seeing a result. */
  private static final KillPlan PLAN = new KillPlan(1);

  private KillRuns() {}

  /**
   * Runs everything and writes the report into the same folder as the raw files. The history of
   * each run is next to them, in a folder of its own.
   *
   * @throws IllegalStateException if E broke its promise, or if a run never finished. The files of
   *     that run are saved by then, but no other run starts and there is no report.
   */
  static void run(String size, Path results) throws Exception {
    int kills = Scenario.rounds(size, 2, 100, 100);
    var folder = Runs.newFolder(size, "B6", results);
    for (var setup : List.of(Setup.E, Setup.D)) {
      var result = run(size, setup, kills, folder.resolve("" + setup));
      result.write(folder);
      var outcome = result.outcome();
      if (!outcome.finished()) {
        throw new IllegalStateException("Setup " + setup + " never finished all events.");
      }
      if (setup == Setup.E && outcome.lost() + outcome.outOfOrder() + outcome.gaps() > 0) {
        throw new IllegalStateException(
            "Setup E lost events or ran them out of order. Inspect the result file.");
      }
    }
    KillReport.write(folder);
    System.out.println("Wrote benchmarks/" + folder.resolve("report.md"));
  }

  private static KillResult run(String size, Setup setup, int kills, Path history)
      throws Exception {
    var commit = Commit.current();
    var machine = Machine.current();
    var startTime = Instant.now();
    return Runner.withContainers((kafka, postgres, connections) -> {
      Files.createDirectories(history);
      try (var run = new RandomKills(setup.demoSetup, PLAN, kafka, postgres, history)) {
        return new KillResult(
            size,
            setup,
            startTime,
            commit,
            machine,
            Runner.versions(postgres),
            PLAN.traffic(),
            KillPlan.RUNS_PER_FAILURE,
            KillPlan.LONGEST_WAIT_MILLIS,
            RandomKills.allSettings(setup.demoSetup, PLAN),
            Runner.postgresSettings(postgres),
            run.run(kills));
      }
    });
  }
}
