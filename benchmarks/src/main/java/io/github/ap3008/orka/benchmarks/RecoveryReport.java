package io.github.ap3008.orka.benchmarks;

import io.github.ap3008.orka.benchmarks.Report.Range;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.TreeMap;
import java.util.function.ToDoubleFunction;
import java.util.stream.Collectors;

/** The report of B4: how long ORKA (E) takes to clear its held events. */
final class RecoveryReport {

  /** All runs with the same number of failing customers and the same target. */
  private record Shape(int customers, int target) {}

  private RecoveryReport() {}

  static void write(Path folder) throws IOException {
    var results = Report.read(folder);
    Report.requireOneJob(results);
    var first = results.getFirst();
    var shapes =
        results.stream()
            .collect(
                Collectors.groupingBy(
                    RecoveryReport::shape,
                    () ->
                        new TreeMap<>(
                            Comparator.comparingInt(Shape::customers)
                                .thenComparingInt(Shape::target)),
                    Collectors.toList()));
    int rounds = shapes.firstEntry().getValue().size();
    for (var runs : shapes.values()) {
      if (runs.size() != rounds
          || runs.stream().anyMatch(run -> !run.settings().equals(runs.getFirst().settings()))) {
        throw new IllegalArgumentException("Every shape needs the same number of equal runs.");
      }
    }
    var text =
        new StringBuilder(
            """
            # Recovery time of ORKA (B4) — %s

            Commit `%s`, %s. Median [smallest–largest] of %d runs each.

            | Shape | Aim | Held at the start | Joined later | Failure lasted (s) | Longest wait for the next attempt (s) | Recovery (s) |
            |---|---|---|---|---|---|---|
            """
                .formatted(Report.label(first), first.commit().id(), Report.load(first), rounds));
    shapes.forEach((shape, runs) -> {
      text.append(
          String.format(
              Locale.ROOT,
              "| %d customer%s | %,d | %s | %s | %s | %s | **%s** |\n",
              shape.customers(),
              shape.customers() == 1 ? "" : "s",
              shape.target(),
              range(runs, 0, Recovery.Summary::heldAtStart),
              range(runs, 0, Recovery.Summary::joinedLater),
              range(runs, 1, run -> run.failureMillis() / 1000.0),
              range(runs, 1, run -> run.longestWaitMillis() / 1000.0),
              range(
                  runs,
                  1,
                  run ->
                      run.recoveryMillis() == null
                          ? Double.POSITIVE_INFINITY
                          : run.recoveryMillis() / 1000.0)));
    });
    var ended = results.stream().filter(result -> recovery(result).trafficEndedFirst()).count();
    if (ended > 0) {
      text.append(
          "\n**The traffic ended before the last hold was lifted in %d of %d runs**, so those times are shorter than they would be under load.\n"
              .formatted(ended, results.size()));
    }
    var precision =
        results.stream()
            .map(result -> recovery(result).precisionMillis())
            .filter(millis -> millis != null)
            .max(Long::compare);
    text.append(
        String.format(
            Locale.ROOT,
            """

            - **Recovery** runs from the moment the handler works again until the last hold is lifted in the database, while the traffic of all customers goes on.%s It includes the wait for the next attempt: ORKA waits up to 60 s, ±20%%, between two attempts, and the longer the failure lasted, the longer that is. The wait is shown for the customer that had to wait longest.
            - The customers failed at once, until the aim was reached. “Held at the start” is what was really held then. “Joined later” are events of the same customers that arrived during the recovery and were held behind the older ones. They had to be cleared too.
            - **`maxHeldPerPartition` is %,d here instead of 10,000**, in B4 only. With the default, the partition would stop, and this would measure the fallback instead of the recovery.
            - One customer’s events can’t run in parallel. Those of many customers can, on ORKA’s 4 workers, but then the recovery also waits for the last of their next attempts. Both shapes get about the same share of the traffic, so both failures last about as long.
            """,
            precision
                .map(millis -> " These times are at most " + millis + " ms too long.")
                .orElse(""),
            first.outcome().holds().maxHeldPerPartition()));
    long stops =
        results.stream()
            .map(result -> result.outcome().holds().fallbacks())
            .mapToLong(fallbacks -> fallbacks.atLimit() + fallbacks.others())
            .sum();
    text.append(
        stops == 0
            ? "- No partition stopped, so this is the recovery alone.\n"
            : "- **Partitions stopped %d times, so this isn’t the recovery alone.**\n"
                .formatted(stops));
    Files.writeString(folder.resolve("report.md"), text.append(Report.promises(results)));
  }

  private static Shape shape(Result result) {
    if (result.setup() != Setup.E || recovery(result) == null) {
      throw new IllegalArgumentException("Expected runs of E that measured a recovery.");
    }
    return new Shape(result.settings().failingCustomers(), result.settings().failUntilHeld());
  }

  private static Recovery.Summary recovery(Result result) {
    return result.outcome().holds().recovery();
  }

  private static Range range(
      List<Result> runs, int decimals, ToDoubleFunction<Recovery.Summary> value) {
    return Range.of(runs.stream().map(RecoveryReport::recovery).mapToDouble(value), decimals);
  }
}
