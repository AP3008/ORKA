package io.github.ap3008.orka.benchmarks;

import java.util.ArrayList;
import java.util.List;

/**
 * B3: what ORKA (E) costs compared with the plain listener (A). {@code benchmarks/README.md}
 * describes the runs.
 */
final class CostRuns {

  private CostRuns() {}

  static Scenario of(String folder, String size) {
    var runs = new ArrayList<PlannedRun>();
    for (int i = 0; i < Scenario.rounds(size, 2, 6, 10); i++) {
      for (var mode : List.of(Mode.CATCH_UP, Mode.STEADY)) {
        for (var setup : pair(i)) {
          runs.add(PlannedRun.of(mode, size, setup, List.of()));
        }
      }
    }
    runs.add(PlannedRun.of(Mode.EVENT_COSTS, size, Setup.E, List.of()));
    return new Scenario(folder, runs, CostReport::write);
  }

  /** A, E, then E, A, and so on. So a drift of the machine doesn't always hit the same setup. */
  static List<Setup> pair(int index) {
    return index % 2 == 0 ? List.of(Setup.A, Setup.E) : List.of(Setup.E, Setup.A);
  }
}
