package io.github.ap3008.orka.benchmarks;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Runs one benchmark and writes one result file, or runs all of B3, B4, B5 or B6, or writes a
 * report. {@code benchmarks/README.md} shows how.
 */
public final class Benchmark {

  private static final Path RESULTS = Path.of("results");
  private static final Map<String, String> NOTHING_FAILS =
      Map.of("failureSeconds", "0", "failingCustomers", "0");

  private static final String USAGE =
      "Use: <size> B3|B4|B6, or <size> B5 [failureDelaySeconds=1], or report [B3|B4|B5|B6] <folder>, or"
          + " [find-maximum|catch-up|steady|event-costs]"
          + " <size> <setup> [maximum=<file>] [folder=<folder>] [<setting>=<number> ...]";

  private Benchmark() {}

  /**
   * The arguments are in {@code benchmarks/README.md}, except the {@link Mode}s of B3 and {@code
   * folder}, with which {@link Runs} starts its processes.
   */
  public static void main(String[] args) throws Exception {
    if (args.length == 2 && args[0].equals("report")) {
      Report.write(Path.of(args[1]));
      return;
    }
    if (args.length == 3 && args[0].equals("report")) {
      var folder = Path.of(args[2]);
      switch (args[1]) {
        case "B3" -> CostReport.write(folder);
        case "B4" -> RecoveryReport.write(folder);
        case "B5" -> LimitReport.write(folder);
        case "B6" -> KillReport.write(folder);
        default -> throw new IllegalArgumentException(USAGE);
      }
      return;
    }
    if (args.length == 2 && args[1].equals("B3")) {
      CostRuns.run(args[0], RESULTS);
      return;
    }
    if (args.length == 2 && args[1].equals("B4")) {
      RecoveryRuns.run(args[0], RESULTS);
      return;
    }
    if (args.length == 2 && args[1].equals("B6")) {
      KillRuns.run(args[0], RESULTS);
      return;
    }
    if ((args.length == 2 || args.length == 3) && args[1].equals("B5")) {
      int failureDelaySeconds =
          switch (args.length == 2 ? "failureDelaySeconds=0" : args[2]) {
            case "failureDelaySeconds=0" -> 0;
            case "failureDelaySeconds=1" -> 1;
            default -> throw new IllegalArgumentException(USAGE);
          };
      LimitRuns.run(args[0], failureDelaySeconds, RESULTS);
      return;
    }
    var words = new ArrayList<>(List.of(args));
    var mode = words.isEmpty() ? Mode.COMPARISON : Mode.of(words.getFirst());
    if (mode != Mode.COMPARISON) {
      words.removeFirst();
    }
    var search = mode == Mode.FIND_MAXIMUM;
    if (words.size() < 2) {
      throw new IllegalArgumentException(USAGE);
    }
    var size = words.get(0);
    var setup = Setup.of(words.get(1));
    var changes = new HashMap<String, String>();
    for (var word : words.subList(2, words.size())) {
      var parts = word.split("=", 2);
      if (parts.length != 2) {
        throw new IllegalArgumentException(USAGE);
      }
      changes.put(parts[0], parts[1]);
    }
    var maximumFile = changes.remove("maximum");
    var folder = Path.of(changes.getOrDefault("folder", RESULTS.toString()));
    changes.remove("folder");
    if (mode == Mode.CATCH_UP) {
      changes.putAll(catchUpSettings(size));
    } else if (mode == Mode.STEADY) {
      changes.putAll(NOTHING_FAILS);
    }
    var commit = Commit.current();
    var machine = Machine.current();
    var startTime = Instant.now();
    var settings =
        mode == Mode.EVENT_COSTS
            ? EventCost.settings(size)
            : settings(size, setup, search, changes);
    HalfOfMaximum half = null;
    if (maximumFile != null) {
      half = HalfOfMaximum.read(Path.of(maximumFile), commit, machine, settings);
      settings = settings.with(Map.of("eventsPerSecond", "" + half.eventsPerSecond()));
    }
    if (settings.eventsPerSecond() == 0 && mode != Mode.EVENT_COSTS) {
      throw new IllegalArgumentException(
          "Choose the load with maximum=<file> or eventsPerSecond=<number>.");
    }

    var runs = new ArrayList<Runner.Run>();
    MaximumSearch.Maximum maximum = null;
    if (search) {
      var base = settings;
      maximum =
          MaximumSearch.find(
              base.eventsPerSecond(),
              load -> {
                runs.add(Runner.run(setup, base.with(Map.of("eventsPerSecond", "" + load)), mode));
                return runs.getLast().outcome();
              });
    } else if (mode == Mode.EVENT_COSTS) {
      runs.add(Runner.eventCosts(settings, size.equals("smoke") ? 20 : 400));
    } else {
      runs.add(Runner.run(setup, settings, mode));
    }
    var run = runs.getLast();
    var file =
        new Result(
                size,
                setup,
                startTime,
                commit,
                machine,
                run.versions(),
                settings,
                half,
                run.application(),
                run.postgres(),
                search ? null : run.outcome(),
                maximum,
                run.eventCosts())
            .write(folder);
    System.out.println("Wrote benchmarks/" + file);
    if (mode == Mode.EVENT_COSTS) {
      return;
    }
    if (setup == Setup.E
        && runs.stream()
            .anyMatch(r -> r.outcome().holds().lost() > 0 || r.outcome().outOfOrder() > 0)) {
      throw new IllegalStateException(
          "Setup E lost events or ran them out of order. Inspect the result file.");
    }
    if (mode.comparesCost()) {
      CostReport.check(run.outcome());
    }
  }

  /**
   * The backlog is as large as the traffic of these settings. With the load of a comparison run,
   * which is half of A's maximum, that is what A handles in 150 seconds at its maximum.
   */
  static Map<String, String> catchUpSettings(String size) {
    var changes = new HashMap<>(NOTHING_FAILS);
    if (size.equals("smoke")) {
      changes.put("eventsPerSecond", "5000");
    } else {
      changes.put("warmUpSeconds", "60");
      changes.put("measuredSeconds", "240");
    }
    return changes;
  }

  static List<Path> resultFiles(Path folder) throws IOException {
    try (var files = Files.list(folder)) {
      return files.filter(file -> file.toString().endsWith(".json")).sorted().toList();
    }
  }

  /** The size, then what a search changes, then what the caller changes. */
  static Settings settings(
      String size, Setup setup, boolean search, Map<String, String> callerChanges) {
    var changes = new HashMap<String, String>();
    if (search) {
      changes.putAll(MaximumSearch.SETTINGS);
    }
    changes.putAll(callerChanges);
    if (search || setup == Setup.A) {
      changes.put("failureSeconds", "0");
    }
    return Settings.of(size).with(changes);
  }
}
