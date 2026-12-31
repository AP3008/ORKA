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

  private Benchmark() {}

  /** The arguments are in {@code benchmarks/README.md}. */
  public static void main(String[] args) throws Exception {
    if (args.length == 2 && args[0].equals("report")) {
      Report.write(Path.of(args[1]));
      return;
    }
    var words = new ArrayList<>(List.of(args));
    var search = words.remove(FIND_MAXIMUM);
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
    var commit = Commit.current();
    var machine = Machine.current();
    var startTime = Instant.now();
    var settings = settings(size, setup, search, changes);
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
    if (setup == Setup.E
        && runs.stream()
            .anyMatch(r ->
                r.outcome().holds().lost() > 0
                    || r.outcome().healthy().counts().outOfOrder()
                            + r.outcome().failing().counts().outOfOrder()
                            + r.outcome().warmUp().outOfOrder()
                        > 0)) {
      throw new IllegalStateException(
          "Setup E lost events or ran them out of order. Inspect the result file.");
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
