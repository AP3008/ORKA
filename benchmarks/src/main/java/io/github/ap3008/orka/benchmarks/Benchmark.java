package io.github.ap3008.orka.benchmarks;

import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Runs one benchmark and writes one result file. {@code benchmarks/README.md} shows how. */
public final class Benchmark {

  private static final Path RESULTS = Path.of("results");
  private static final String FIND_MAXIMUM = "find-maximum";
  private static final String USAGE =
      "Use: [find-maximum] <size> <setup> [maximum=<file>] [<setting>=<number> ...]";

  /** Each step of a search is shorter than a comparison run, because there are many. */
  private static final Map<String, String> SEARCH_SETTINGS =
      Map.of(
          "eventsPerSecond", "500",
          "warmUpSeconds", "30",
          "measuredSeconds", "60",
          "drainLimitSeconds", "30");

  private Benchmark() {}

  public static void main(String[] args) throws Exception {
    var words = new ArrayList<>(List.of(args));
    var search = words.remove(FIND_MAXIMUM);
    if (words.size() < 2) {
      throw new IllegalArgumentException(USAGE);
    }
    var size = words.get(0);
    var setup = Setup.valueOf(words.get(1));
    var changes = new HashMap<String, String>();
    for (var word : words.subList(2, words.size())) {
      var parts = word.split("=", 2);
      if (parts.length != 2) {
        throw new IllegalArgumentException(USAGE);
      }
      changes.put(parts[0], parts[1]);
    }
    var maximumFile = changes.remove("maximum");
    if (search || !setup.fails) {
      changes.put("failingCustomers", "0");
    }

    var commit = Commit.current();
    var machine = Machine.current();
    var startTime = Instant.now();
    var settings = Settings.of(size);
    if (search) {
      settings = settings.with(SEARCH_SETTINGS);
    }
    settings = settings.with(changes);
    HalfOfMaximum half = null;
    if (maximumFile != null) {
      half = HalfOfMaximum.read(Path.of(maximumFile), commit, machine, settings);
      settings = settings.with(Map.of("eventsPerSecond", "" + half.eventsPerSecond()));
    }
    if (settings.eventsPerSecond() == 0) {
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
                runs.add(Runner.run(setup, base.with(Map.of("eventsPerSecond", "" + load))));
                return runs.getLast().outcome();
              });
    } else {
      runs.add(Runner.run(setup, settings));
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
                maximum)
            .write(RESULTS);
    System.out.println("Wrote benchmarks/" + file);
  }
}
