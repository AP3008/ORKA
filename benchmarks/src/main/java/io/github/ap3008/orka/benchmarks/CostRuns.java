package io.github.ap3008.orka.benchmarks;

import java.nio.file.Path;
import java.util.List;

/**
 * B3: what ORKA (E) costs compared with the plain listener (A). {@code benchmarks/README.md}
 * describes the runs.
 */
final class CostRuns {

  private CostRuns() {}

  /** Runs everything and writes the report into the same folder as the raw files. */
  static void run(String size, Path results) throws Exception {
    int pairs = Runs.rounds(size, 2, 6, 10);
    var runs = new Runs(size, "B3", results);
    runs.findLoad();
    for (int i = 0; i < pairs; i++) {
      for (var mode : List.of(Mode.CATCH_UP, Mode.STEADY)) {
        for (var setup : pair(i)) {
          runs.start(List.of(mode.word, size, setup.toString()));
        }
      }
    }
    runs.startWithoutLoad(List.of(Mode.EVENT_COSTS.word, size, "E"));
    CostReport.write(runs.folder);
    System.out.println("Wrote benchmarks/" + runs.folder.resolve("report.md"));
  }

  /** A, E, then E, A, and so on. So a drift of the machine doesn't always hit the same setup. */
  static List<Setup> pair(int index) {
    return index % 2 == 0 ? List.of(Setup.A, Setup.E) : List.of(Setup.E, Setup.A);
  }
}
