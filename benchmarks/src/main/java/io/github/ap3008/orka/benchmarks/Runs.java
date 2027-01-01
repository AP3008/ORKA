package io.github.ap3008.orka.benchmarks;

import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * The runs of one scenario, in a new folder. Every run is a process of its own, so that none
 * inherits compiled code or memory from the one before.
 */
final class Runs {

  final Path folder;
  private final String size;

  /** What every run gets on top of its own arguments. */
  private final List<String> load = new ArrayList<>();

  Runs(String size, String scenario, Path results) {
    this.size = size;
    folder =
        results.resolve(Instant.now().toString().replace(':', '-') + "-" + size + "-" + scenario);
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

  /** From now on, every run gets half of A's maximum, except in {@code smoke}. */
  void findLoad() throws Exception {
    if (!size.equals("smoke")) {
      var search = folder.resolve("search");
      start(search, List.of(Mode.FIND_MAXIMUM.word, size, "A"));
      load.add("maximum=" + Benchmark.resultFiles(search).getFirst());
    }
  }

  void start(List<String> arguments) throws Exception {
    var all = new ArrayList<>(arguments);
    all.addAll(load);
    start(folder, all);
  }

  void startWithoutLoad(List<String> arguments) throws Exception {
    start(folder, arguments);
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
