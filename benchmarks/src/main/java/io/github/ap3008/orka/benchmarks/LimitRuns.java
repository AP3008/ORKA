package io.github.ap3008.orka.benchmarks;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/** B5: B1 again, with more and more failing customers. */
final class LimitRuns {

  static final Set<Setup> SETUPS = EnumSet.complementOf(EnumSet.of(Setup.A));

  private LimitRuns() {}

  /** Two rounds of {@code trial} fit into one job, and three might not. */
  static Scenario of(String folder, String size, int failureDelaySeconds) {
    var smoke = size.equals("smoke");
    var runs = new ArrayList<PlannedRun>();
    for (int i = 0; i < Scenario.rounds(size, 1, 2, 5); i++) {
      for (int customers : smoke ? List.of(1, 10) : List.of(1, 10, 100, 1_000)) {
        for (var setup : SETUPS) {
          runs.add(
              PlannedRun.of(
                  Mode.COMPARISON,
                  size,
                  setup,
                  List.of(
                      "firstFailingCustomer=" + (smoke ? 10 : 100),
                      "failingCustomers=" + customers,
                      "failureDelaySeconds=" + failureDelaySeconds)));
        }
      }
    }
    return new Scenario(folder, runs, LimitReport::write);
  }
}
