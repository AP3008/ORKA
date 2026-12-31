package io.github.ap3008.orka.benchmarks;

import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * B3: what ORKA (E) costs compared with the plain listener (A). {@code benchmarks/README.md}
 * describes the runs. Every run is a process of its own, so that none inherits compiled code or
 * memory from the one before.
 */
final class CostRuns {

  private CostRuns() {}

  /** Runs everything and writes the report into the same folder as the raw files. */
  static void run(String size, Path results) throws Exception {
    var pairs =
        switch (size) {
          case "smoke" -> 2;
          case "trial" -> 6;
          case "full" -> 10;
          default -> throw new IllegalArgumentException("Unknown size: " + size);
        };
    var folder = results.resolve(Instant.now().toString().replace(':', '-') + "-" + size + "-B3");
    var search = folder.resolve("search");
    var loads = new ArrayList<String>();
    if (!size.equals("smoke")) {
      start(search, List.of(Benchmark.FIND_MAXIMUM, size, "A"));
      loads.add("maximum=" + Benchmark.resultFiles(search).getFirst());
    }
    for (int i = 0; i < pairs; i++) {
      for (var kind : List.of(Benchmark.CATCH_UP, Benchmark.STEADY)) {
        for (var setup : pair(i)) {
          var arguments = new ArrayList<>(List.of(kind, size, setup.toString()));
          arguments.addAll(loads);
          start(folder, arguments);
        }
      }
    }
    start(folder, List.of(Benchmark.EVENT_COSTS, size, "E"));
    CostReport.write(folder);
    System.out.println("Wrote benchmarks/" + folder.resolve("report.md"));
  }

  /** A, E, then E, A, and so on. So a drift of the machine doesn't always hit the same setup. */
  static List<Setup> pair(int index) {
    return index % 2 == 0 ? List.of(Setup.A, Setup.E) : List.of(Setup.E, Setup.A);
  }

  private static void start(Path folder, List<String> arguments) throws Exception {
    var command =
        new ArrayList<>(
            List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                "-Dorka.version=" + Objects.requireNonNull(System.getProperty("orka.version")),
                Benchmark.class.getName()));
    command.addAll(arguments);
    command.add("folder=" + folder);
    System.out.println(String.join(" ", arguments));
    if (new ProcessBuilder(command).inheritIO().start().waitFor() != 0) {
      throw new IllegalStateException("Failed: " + String.join(" ", arguments));
    }
  }
}
