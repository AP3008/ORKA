package io.github.ap3008.orka.benchmarks;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import org.springframework.util.FileSystemUtils;
import tools.jackson.core.JacksonException;

/**
 * Works through the runs of one or more scenarios in one folder, and leaves out those that the
 * folder already has. Every run is a process of its own, so that none inherits compiled code or
 * memory from the one before.
 *
 * <p>A run writes into {@code unfinished}, and its output moves to its place only once the process
 * has succeeded. So a run that was killed leaves nothing that counts as done or that a report
 * reads. The output of a run that failed by itself moves to {@code failed}, and as long as that
 * folder is there, nothing starts.
 */
final class Runs {

  /** Starts a process with these arguments and returns its exit code. */
  interface Starter {
    int start(List<String> arguments) throws Exception;
  }

  private final Path folder;
  private final Starter starter;

  Runs(Path folder, Starter starter) {
    this.folder = folder;
    this.starter = starter;
  }

  /** Runs one scenario in a new folder. */
  static void runOne(String size, String name, Path results, Function<String, Scenario> scenario)
      throws Exception {
    new Runs(newFolder(size, name, results), Runs::startProcess)
        .run(withSearch(size, List.of(scenario.apply(""))));
  }

  /** Runs B1 to B6, always in the same folder, so that a second start continues the first. */
  static void runAll(String size, Path results) throws Exception {
    new Runs(results.resolve("all-" + size), Runs::startProcess)
        .run(withSearch(size, Scenario.all(size)));
  }

  static Path newFolder(String size, String name, Path results) {
    return results.resolve(Instant.now().toString().replace(':', '-') + "-" + size + "-" + name);
  }

  /** {@code smoke} has loads of its own. */
  private static List<Scenario> withSearch(String size, List<Scenario> scenarios) {
    return size.equals("smoke")
        ? scenarios
        : Report.joined(List.of(Scenario.search(size)), scenarios);
  }

  /**
   * Runs what is missing, and writes the report of each scenario once its runs are complete. A
   * report that fails doesn't keep the later runs from starting.
   *
   * @throws IllegalStateException if a run or a report failed
   */
  void run(List<Scenario> scenarios) throws Exception {
    var failed = folder.resolve("failed");
    if (Files.exists(failed)) {
      throw new IllegalStateException(
          "An earlier run failed and isn't repeated by itself. Look at benchmarks/%s. To repeat it, rename that folder first."
              .formatted(failed));
    }
    var missing = new LinkedHashMap<Path, PlannedRun>();
    var total = 0;
    for (var scenario : scenarios) {
      for (int i = 0; i < scenario.runs().size(); i++) {
        total++;
        if (!isDone(folder.resolve(scenario.output(i)))) {
          missing.put(scenario.output(i), scenario.runs().get(i));
        }
      }
    }
    log("%d runs in total. %s".formatted(total, estimate(missing.values())));
    var failedReports = new ArrayList<String>();
    for (var scenario : scenarios) {
      for (int i = 0; i < scenario.runs().size(); i++) {
        var run = missing.get(scenario.output(i));
        if (run != null) {
          log(
              "%s, %d of %d left, about %s: %s"
                  .formatted(
                      scenario.output(i),
                      missing.size(),
                      total,
                      hours(sum(missing.values(), PlannedRun::expected)),
                      String.join(" ", run.arguments())));
          start(run, scenario.output(i));
          missing.remove(scenario.output(i));
        }
      }
      var files = folder.resolve(scenario.folder());
      try {
        scenario.report().write(files);
        log("Everything of benchmarks/" + files + " is done.");
      } catch (IllegalArgumentException | IOException e) {
        log("The report of benchmarks/" + files + " failed: " + e);
        failedReports.add(files.toString());
      }
    }
    if (!failedReports.isEmpty()) {
      throw new IllegalStateException("All runs are done, but reports failed: " + failedReports);
    }
  }

  private void start(PlannedRun run, Path output) throws Exception {
    var unfinished = folder.resolve("unfinished");
    var leftOver = onlyEntry(unfinished);
    if (leftOver != null && Files.isRegularFile(leftOver) && isDone(leftOver)) {
      throw keepFailed(leftOver, output);
    }
    FileSystemUtils.deleteRecursively(unfinished);
    var arguments = new ArrayList<>(run.arguments());
    var maximum = folder.resolve("search").resolve("001-A.json");
    if (run.underLoad() && Files.exists(maximum)) {
      arguments.add("maximum=" + maximum);
    }
    arguments.add("folder=" + unfinished);
    int exit = starter.start(arguments);
    var written = onlyEntry(unfinished);
    if (exit != 0) {
      if (written == null) {
        throw new IllegalStateException(
            output + " failed without a result. The next start runs it again.");
      }
      throw keepFailed(written, output);
    }
    move(Objects.requireNonNull(written), folder.resolve(output));
  }

  /**
   * Also for a run that was killed after it had written its result: nothing shows whether it was
   * about to fail, so it isn't repeated either.
   */
  private IllegalStateException keepFailed(Path written, Path output) throws IOException {
    var failed = folder.resolve("failed").resolve(output.toString().replace('/', '-'));
    move(written, failed);
    return new IllegalStateException(
        output + " failed, or was killed at its very end. Its files are in benchmarks/" + failed);
  }

  private static Path onlyEntry(Path folder) throws IOException {
    if (!Files.exists(folder)) {
      return null;
    }
    try (var entries = Files.list(folder)) {
      return entries.findFirst().orElse(null);
    }
  }

  private static void move(Path from, Path to) throws IOException {
    FileSystemUtils.deleteRecursively(to);
    Files.createDirectories(to.getParent());
    Files.move(from, to, StandardCopyOption.ATOMIC_MOVE);
  }

  /** A file can be cut short although it was moved here, if the machine lost its power. */
  private static boolean isDone(Path output) throws IOException {
    if (!Files.exists(output)) {
      return false;
    }
    var files = Files.isDirectory(output) ? Benchmark.resultFiles(output) : List.of(output);
    try {
      return !files.isEmpty()
          && files.stream().allMatch(file -> Result.JSON.readTree(file).isObject());
    } catch (JacksonException e) {
      return false;
    }
  }

  /** From the same runs that are worked through, so that it can't say anything else. */
  static String estimate(Collection<PlannedRun> missing) {
    var expected = sum(missing, PlannedRun::expected);
    return "%d runs are missing. Expected time: %s, and %s if every run needs its whole drain limit."
        .formatted(
            missing.size(),
            hours(expected),
            hours(expected.plus(sum(missing, PlannedRun::drainLimit))));
  }

  private static Duration sum(
      Collection<PlannedRun> runs, Function<PlannedRun, Duration> duration) {
    return runs.stream().map(duration).reduce(Duration.ZERO, Duration::plus);
  }

  private static String hours(Duration duration) {
    return duration.toHours() + " h " + duration.toMinutesPart() + " min";
  }

  private static void log(String text) {
    System.out.println(Instant.now().truncatedTo(ChronoUnit.SECONDS) + " " + text);
  }

  private static int startProcess(List<String> arguments) throws Exception {
    var command =
        new ArrayList<>(
            List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                "-Dorka.version=" + Objects.requireNonNull(System.getProperty("orka.version")),
                Benchmark.class.getName()));
    command.addAll(arguments);
    return new ProcessBuilder(command).inheritIO().start().waitFor();
  }
}
