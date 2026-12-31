package io.github.ap3008.orka.benchmarks;

import io.github.ap3008.orka.benchmarks.EventCost.Kind;
import io.github.ap3008.orka.benchmarks.Report.Range;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.ToDoubleFunction;
import java.util.function.ToIntFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

/** The report of B3: what ORKA (E) costs compared with the plain listener (A). */
final class CostReport {

  /** The sending thread still looks ten times per second whether every event is handled. */
  private static final double MOST_GENERATOR_PERCENT = 1;

  /** What the lost throughput means. */
  enum Verdict {
    GOAL_MET("Goal met"),
    ABOVE_GOAL("Above goal"),
    STOP("Stop and rethink");

    final String label;

    Verdict(String label) {
      this.label = label;
    }

    /** Decides on the unrounded percentage. Less than 0 means that E was faster. */
    static Verdict of(double lostPercent) {
      return lostPercent <= 3 ? GOAL_MET : lostPercent < 10 ? ABOVE_GOAL : STOP;
    }
  }

  /** One run of A and the run of E beside it. */
  private record Pair(Outcome a, Outcome e) {
    /** (E - A) / A. */
    double change(ToDoubleFunction<Outcome> value) {
      var ofA = value.applyAsDouble(a);
      return 100 * (value.applyAsDouble(e) - ofA) / ofA;
    }

    double lostThroughput() {
      return lostPercent(a.backlog().eventsPerSecond(), e.backlog().eventsPerSecond());
    }
  }

  private CostReport() {}

  static double lostPercent(double ofA, double ofE) {
    return 100 * (ofA - ofE) / ofA;
  }

  /** Rounds to one decimal, or to as many as it takes to not contradict the verdict. */
  static String percent(double value) {
    int decimals = 1;
    var rounded = BigDecimal.valueOf(value).setScale(decimals, RoundingMode.HALF_UP);
    while (Verdict.of(rounded.doubleValue()) != Verdict.of(value)) {
      rounded = BigDecimal.valueOf(value).setScale(++decimals, RoundingMode.HALF_UP);
    }
    return rounded.stripTrailingZeros().toPlainString() + "%";
  }

  static void write(Path folder) throws IOException {
    var results =
        Report.read(folder).stream().sorted(Comparator.comparing(Result::startTime)).toList();
    var costs =
        results.stream()
            .filter(result -> result.eventCosts() != null)
            .flatMap(result -> result.eventCosts().stream())
            .toList();
    var runs = results.stream().filter(result -> result.outcome() != null).toList();
    var catchUp = pairs(runs.stream().filter(run -> run.outcome().backlog() != null).toList());
    var steady = pairs(runs.stream().filter(run -> run.outcome().backlog() == null).toList());
    if (costs.isEmpty()) {
      throw new IllegalArgumentException("The costs per event are missing.");
    }
    var first = results.getFirst();
    for (var result : results) {
      if ((result.commit().uncommittedChanges() && !first.size().equals("smoke"))
          || !result.commit().equals(first.commit())
          || !result.machine().equals(first.machine())
          || !result.size().equals(first.size())) {
        throw new IllegalArgumentException("Expected clean runs from one commit, machine, size.");
      }
    }
    Files.writeString(
        folder.resolve("report.md"),
        throughput(first, catchUp) + steady(runs, steady) + perEvent(costs));
  }

  /** Refuses a run that can't be compared, so that a job can stop at the first one. */
  static void check(Outcome outcome) {
    var counts = outcome.healthy().counts();
    if (outcome.gaveUp()
        || outcome.failedSends() != 0
        || outcome.failing().counts().sent() != 0
        || counts.handled() != counts.sent()
        || counts.failedRuns() != 0
        || outcome.usage() == null) {
      throw new IllegalArgumentException("Expected a complete run with nothing failing.");
    }
    if (outcome.backlog() != null) {
      if (outcome.backlog().tooShort()) {
        throw new IllegalArgumentException(
            "The time with work for every consumer thread was too short.");
      }
      if (generatorPercent(outcome.usage()) > MOST_GENERATOR_PERCENT) {
        throw new IllegalArgumentException(
            "The generator wasn't idle while the setup caught up on the backlog.");
      }
    }
  }

  /** The generator's CPU time in percent of the app's. */
  private static double generatorPercent(Usage usage) {
    return 100.0 * usage.generatorCpuMicros() / usage.appCpuMicros();
  }

  private static List<Pair> pairs(List<Result> runs) {
    if (runs.isEmpty() || runs.size() % 2 != 0) {
      throw new IllegalArgumentException("Every run of A needs one of E.");
    }
    var first = runs.getFirst();
    var pairs = new ArrayList<Pair>();
    for (int i = 0; i < runs.size(); i += 2) {
      var pair =
          runs.subList(i, i + 2).stream()
              .collect(Collectors.toMap(Result::setup, Result::outcome, (one, other) -> one));
      if (pair.size() != 2 || !pair.containsKey(Setup.A) || !pair.containsKey(Setup.E)) {
        throw new IllegalArgumentException("Every run of A needs one of E beside it.");
      }
      pairs.add(new Pair(pair.get(Setup.A), pair.get(Setup.E)));
    }
    for (var run : runs) {
      if (!run.settings().equals(first.settings())
          || !Objects.equals(run.halfOfMaximum(), first.halfOfMaximum())) {
        throw new IllegalArgumentException("Expected runs of one job with the same load.");
      }
      check(run.outcome());
      if (run.outcome().backlog() != null
          && run.outcome().backlog().events() != first.outcome().backlog().events()) {
        throw new IllegalArgumentException("Expected the same backlog in every run.");
      }
    }
    return pairs;
  }

  private static String throughput(Result first, List<Pair> pairs) {
    var losses = pairs.stream().mapToDouble(Pair::lostThroughput).toArray();
    var loss = Range.of(pairs.stream().mapToDouble(Pair::lostThroughput), 1);
    var verdict = Verdict.of(loss.median());
    var text = new StringBuilder();
    text.append(
        "# %s: ORKA lost %s of the throughput while catching up on a backlog — %s\n\n"
            .formatted(
                verdict.label,
                percent(loss.median()),
                first.size().equals("trial")
                    ? "trial run on a shared machine, not a headline result"
                    : first.size()));
    text.append(
        "Goal: at most 3%. 10% or more: stop and rethink. Lost is (A − E) / A, for each run of A (plain listener) and the run of E (ORKA) beside it. Below 0%, E was faster.\n\n");
    text.append(
        IntStream.range(0, losses.length)
            .mapToObj(i -> "| " + (i + 1) + " | " + percent(losses[i]) + " |\n")
            .collect(Collectors.joining("", "| Pair | Lost |\n|---|---|\n", "")));
    text.append(
        "| **Median [smallest–largest]** | **%s** [%s to %s] |\n\n"
            .formatted(percent(loss.median()), percent(loss.low()), percent(loss.high())));
    if (loss.high() - loss.low() > Math.abs(loss.median())) {
      text.append(
          "**The pairs are further apart than the difference between A and E**, so these runs can't tell it from noise.\n\n");
    }
    if (Verdict.of(loss.low()) != Verdict.of(loss.high())) {
      text.append(
          "**The pairs don't agree on the verdict**: they range from “%s” to “%s”.\n\n"
              .formatted(Verdict.of(loss.low()).label, Verdict.of(loss.high()).label));
    }
    var shortest =
        pairs.stream()
            .flatMapToLong(pair ->
                LongStream.of(pair.a().backlog().windowMillis(), pair.e().backlog().windowMillis()))
            .min()
            .orElseThrow();
    var busiestGenerator =
        pairs.stream()
            .flatMap(pair -> Stream.of(pair.a().usage(), pair.e().usage()))
            .mapToDouble(CostReport::generatorPercent)
            .max()
            .orElseThrow();
    text.append(
        "| | A | E |\n|---|---|---|\n| Events/s while catching up | %s | %s |\n\n"
            .formatted(
                range(pairs, Pair::a, run -> run.backlog().eventsPerSecond(), 0),
                range(pairs, Pair::e, run -> run.backlog().eventsPerSecond(), 0)));
    text.append(
        "This is the throughput while catching up on a backlog of %d events, not the highest load that a setup sustains. Never compare it with A’s maximum in the reports of B1 and B2. It is counted after the first fifth of the backlog and until the first partition runs empty, at least %.1f s in these runs, so every consumer thread had work. All events were in Kafka before. The generator used at most %.2f%% as much CPU time as the app meanwhile.\n\nCommit `%s`, %s with %d cores.\n"
            .formatted(
                pairs.getFirst().a().backlog().events(),
                shortest / 1000.0,
                busiestGenerator,
                first.commit().id(),
                first.machine().cpu(),
                first.machine().cores()));
    return text.toString();
  }

  private static String steady(List<Result> runs, List<Pair> pairs) {
    var run = runs.stream().filter(r -> r.outcome().backlog() == null).findFirst().orElseThrow();
    var half = run.halfOfMaximum();
    var text =
        new StringBuilder(
            "\n## At the same load, with nothing failing\n\n%d events/s for A and E%s. Median [smallest–largest] of %d runs each. The difference is (E − A) / A for each pair.\n\n"
                .formatted(
                    run.settings().eventsPerSecond(),
                    half == null
                        ? ""
                        : ", which is 50% of A’s highest sustained load of "
                            + half.maximumEventsPerSecond()
                            + " events/s, found in the same job",
                    pairs.size()));
    text.append("| | A | E | Difference in % |\n|---|---|---|---|\n");
    row(text, pairs, "p50 delay (ms)", 1, o -> o.healthy().delayMicros().p50() / 1000.0);
    row(text, pairs, "p99 delay (ms)", 1, o -> o.healthy().delayMicros().p99() / 1000.0);
    row(text, pairs, "CPU time per event, app (µs)", 1, o -> perEvent(o, Usage::appCpuMicros));
    row(
        text,
        pairs,
        "CPU time per event, generator (µs)",
        1,
        o -> perEvent(o, Usage::generatorCpuMicros));
    row(
        text,
        pairs,
        "Allocated per event, app (bytes)",
        0,
        o -> perEvent(o, Usage::appAllocatedBytes));
    row(
        text,
        pairs,
        "Allocated per event, generator (bytes)",
        0,
        o -> perEvent(o, Usage::generatorAllocatedBytes));
    row(
        text,
        pairs,
        "Heap after a full GC (MiB)",
        1,
        o -> o.usage().heapAfterGcBytes() / 1024.0 / 1024);
    return text.append(
            "\nThe generator runs in the app’s process. Its threads are taken out of the app’s CPU time and allocation, but garbage collection isn’t split, and the heap includes both. That makes the difference in heap look smaller than it is. The benchmark’s own bookkeeping counts as the app’s and is the same for A and E.\n")
        .toString();
  }

  private static double perEvent(Outcome outcome, ToDoubleFunction<Usage> total) {
    return total.applyAsDouble(outcome.usage()) / outcome.usage().events();
  }

  private static void row(
      StringBuilder text,
      List<Pair> pairs,
      String name,
      int decimals,
      ToDoubleFunction<Outcome> value) {
    var change = Range.of(pairs.stream().mapToDouble(pair -> pair.change(value)), 1);
    text.append(
        "| %s | %s | %s | %s [%s to %s] |\n"
            .formatted(
                name,
                range(pairs, Pair::a, value, decimals),
                range(pairs, Pair::e, value, decimals),
                change.number(change.median()),
                change.number(change.low()),
                change.number(change.high())));
  }

  private static Range range(
      List<Pair> pairs,
      Function<Pair, Outcome> side,
      ToDoubleFunction<Outcome> value,
      int decimals) {
    return Range.of(pairs.stream().map(side).mapToDouble(value), decimals);
  }

  private static String perEvent(List<EventCost> costs) {
    var text =
        new StringBuilder(
            """

            ## Per event, on the consumer thread

            One event at a time, in runs of their own, with a handler that doesn't use the database. Counted at the Kafka client and JDBC from the poll that returns the event to the next poll. A healthy event's progress save is Spring's own. Median [smallest–largest].

            | Event | Events | Progress saves | Database transactions | SQL statements | Time (ms) | Time more than healthy (ms) |
            |---|---|---|---|---|---|---|
            """);
    var healthy = time(costs, Kind.HEALTHY).median();
    for (var kind : Kind.values()) {
      var time = time(costs, kind);
      text.append(
          "| %s | %d | %s | %s | %s | %s | %s |\n"
              .formatted(
                  kind.label,
                  costs.stream().filter(cost -> cost.kind() == kind).count(),
                  count(costs, kind, EventCost::progressSaves),
                  count(costs, kind, EventCost::transactions),
                  count(costs, kind, EventCost::statements),
                  time,
                  kind == Kind.HEALTHY
                      ? "–"
                      : BigDecimal.valueOf(time.median() - healthy)
                          .setScale(2, RoundingMode.HALF_UP)));
    }
    return text.append(
            "\nFrom 80% of `maxHeldPerPartition`, ORKA counts the partition’s held events in a transaction of its own before it stores one. SQL statements include the three that set up each transaction.\n")
        .toString();
  }

  private static Range time(List<EventCost> costs, Kind kind) {
    return Range.of(
        costs.stream().filter(cost -> cost.kind() == kind).mapToDouble(c -> c.micros() / 1000.0),
        2);
  }

  /** One number if it was the same for every event. */
  private static String count(List<EventCost> costs, Kind kind, ToIntFunction<EventCost> count) {
    var counts =
        costs.stream().filter(cost -> cost.kind() == kind).mapToInt(count).summaryStatistics();
    return counts.getMin() == counts.getMax()
        ? "" + counts.getMin()
        : counts.getMin() + " to " + counts.getMax();
  }
}
