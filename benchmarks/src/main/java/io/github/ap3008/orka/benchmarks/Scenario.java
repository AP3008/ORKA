package io.github.ap3008.orka.benchmarks;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

/**
 * The runs of one scenario, in their order, and its report.
 *
 * @param folder where its files go, or empty if it is the only one
 */
record Scenario(String folder, List<PlannedRun> runs, ReportWriter report) {

  /** Writes a report next to the raw files that it reads. */
  interface ReportWriter {
    void write(Path folder) throws IOException;
  }

  /** The load of every other scenario comes from this one. */
  static Scenario search(String size) {
    return new Scenario(
        "search", List.of(PlannedRun.of(Mode.FIND_MAXIMUM, size, Setup.A, List.of())), files -> {});
  }

  /** B1 to B6. B5 is last, because it takes longer than all others together. */
  static List<Scenario> all(String size) {
    return List.of(
        ComparisonRuns.of("B1-B2-0", size, 0, List.of(Setup.values())),
        ComparisonRuns.of("B1-B2-1", size, 1, List.of(Setup.values())),
        CostRuns.of("B3", size),
        RecoveryRuns.of("B4", size),
        new Scenario("B6", List.of(PlannedRun.kills(size)), KillReport::write),
        LimitRuns.of("B5-0", size, 0),
        LimitRuns.of("B5-1", size, 1));
  }

  /** How many times a scenario is repeated. */
  static int rounds(String size, int smoke, int trial, int full) {
    return switch (size) {
      case "smoke" -> smoke;
      case "trial" -> trial;
      case "full" -> full;
      default -> throw new IllegalArgumentException("Unknown size: " + size);
    };
  }

  /** The file or folder that a run ends up as. Its number keeps the order of the runs visible. */
  Path output(int index) {
    var setup = runs.get(index).setup();
    return setup == null
        ? Path.of(folder)
        : Path.of(folder, "%03d-%s.json".formatted(index + 1, setup));
  }
}
