package io.github.ap3008.orka.benchmarks;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/** B1 and B2: every setup, first with the busiest customer failing and then with a medium one. */
final class ComparisonRuns {

  /** With the usual load of {@code smoke}, the medium customer gets no event while it fails. */
  private static final int SMOKE_EVENTS_PER_SECOND = 2_000;

  private ComparisonRuns() {}

  static Scenario of(String folder, String size, int failureDelaySeconds, List<Setup> setups) {
    if (setups.isEmpty() || Set.copyOf(setups).size() != setups.size()) {
      throw new IllegalArgumentException("Name every setup once.");
    }
    var runs = new ArrayList<PlannedRun>();
    for (int i = 0; i < Scenario.rounds(size, 1, 3, 5); i++) {
      for (int rank : Report.RANKS) {
        for (var setup : setups) {
          var changes =
              new ArrayList<>(
                  List.of(
                      "firstFailingCustomer=" + rank,
                      "failureDelaySeconds=" + failureDelaySeconds));
          if (size.equals("smoke")) {
            changes.add("eventsPerSecond=" + SMOKE_EVENTS_PER_SECOND);
          }
          runs.add(PlannedRun.of(Mode.COMPARISON, size, setup, changes));
        }
      }
    }
    return new Scenario(folder, runs, Report::write);
  }
}
