package io.github.ap3008.orka.benchmarks;

import java.nio.file.Path;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/** B5: B1 again, with more and more failing customers. */
final class LimitRuns {

  static final Set<Setup> SETUPS = EnumSet.complementOf(EnumSet.of(Setup.A));

  private LimitRuns() {}

  /**
   * Runs everything and writes the report into the same folder as the raw files. Two rounds of
   * {@code trial} fit into one job, and three might not.
   */
  static void run(String size, int failureDelaySeconds, Path results) throws Exception {
    int rounds = Runs.rounds(size, 1, 2, 5);
    var smoke = size.equals("smoke");
    var runs = new Runs(size, "B5", results);
    runs.findLoad();
    for (int i = 0; i < rounds; i++) {
      for (int customers : smoke ? List.of(1, 10) : List.of(1, 10, 100, 1_000)) {
        for (var setup : SETUPS) {
          runs.start(
              List.of(
                  size,
                  setup.toString(),
                  "firstFailingCustomer=" + (smoke ? 10 : 100),
                  "failingCustomers=" + customers,
                  "failureDelaySeconds=" + failureDelaySeconds));
        }
      }
    }
    LimitReport.write(runs.folder);
    System.out.println("Wrote benchmarks/" + runs.folder.resolve("report.md"));
  }
}
