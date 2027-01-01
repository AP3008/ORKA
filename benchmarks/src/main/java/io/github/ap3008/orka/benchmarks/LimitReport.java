package io.github.ap3008.orka.benchmarks;

import io.github.ap3008.orka.benchmarks.Report.Range;
import io.github.ap3008.orka.benchmarks.Report.Row;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** The report of B5: from how many failing customers ORKA (E) no longer helps. */
final class LimitReport {

  private static final String BUSIEST_CUSTOMER_TRIAL =
      "https://github.com/AP3008/ORKA/actions/runs/52919009341";

  /** One number of failing customers, with the runs of every setup. */
  private record Point(int customers, Map<Setup, Row> rows) {

    double ofE() {
      return rows.get(Setup.E).p99OfAll().median();
    }

    /** The better of the two Spring setups that lose no event and keep the order. */
    Setup best() {
      return rows.get(Setup.B_GROWING).p99OfAll().median()
              < rows.get(Setup.B_FIXED).p99OfAll().median()
          ? Setup.B_GROWING
          : Setup.B_FIXED;
    }

    boolean helped() {
      return ofE() < rows.get(best()).p99OfAll().median();
    }

    /**
     * The p50 and the p99 point in opposite directions, so "helps" is only half of the truth. As
     * everywhere in the report, ranges of p50 that overlap establish no difference.
     */
    boolean mixed() {
      var orka = rows.get(Setup.E).p50OfAll();
      var other = rows.get(best()).p50OfAll();
      return !undecided() && (helped() ? orka.low() > other.high() : orka.high() < other.low());
    }

    /** Too many healthy events didn't finish in any of the three setups. */
    boolean undecided() {
      return Double.isInfinite(ofE()) && Double.isInfinite(rows.get(best()).p99OfAll().median());
    }

    /** The failing customers' share of all measured events. It is the same in every run. */
    double failingPercent() {
      var run = rows.get(Setup.E).runs().getFirst();
      double failing = run.failing().counts().sent();
      return 100 * failing / (failing + run.healthy().counts().sent());
    }
  }

  private LimitReport() {}

  static void write(Path folder) throws IOException {
    var results = Report.read(folder);
    Report.requireOneJob(results);
    var points = points(results);
    var first = results.getFirst();
    var text =
        new StringBuilder(
            String.format(
                Locale.ROOT,
                """
                # Where ORKA stops helping (B5) — %s — %s

                **%s; this is only true for failing customers from rank %d by traffic on, because the busiest customer alone already [reaches ORKA’s hold limit](%s), and then ORKA is worse than both of Spring’s blocking retries.**

                “Helps” means: the median p99 delay of the healthy customers is lower with ORKA than with the better of `B-growing` and `B-fixed`, compared before rounding. The median delay (p50) doesn’t decide, but it is shown, and the sentence above says where it points the other way and the ranges don’t overlap. Those two are the Spring setups that lose no event and run none out of order. `C` drops events and `D` runs them out of order, so they are shown below but don’t count here, however low their delays are. Events that didn’t finish count as the slowest.

                Commit `%s`, %s. Runs per setup and number of failing customers: %d (a trial has 2, because 3 might not fit into one job). Median [smallest–largest]. Ranges that overlap don’t establish a difference.

                | Failing customers | Their share of all events | p99 with ORKA (ms) | p99 with the better blocking retry (ms) | p50 with ORKA (ms) | p50 with that retry (ms) | ORKA helps |
                |---|---|---|---|---|---|---|
                """,
                Report.label(first),
                Report.failures(first),
                verdict(first.settings().customers(), points) + mixed(points),
                first.settings().firstFailingCustomer(),
                BUSIEST_CUSTOMER_TRIAL,
                first.commit().id(),
                Report.load(first),
                points.getFirst().rows().get(Setup.E).runs().size()));
    for (var point : points) {
      var orka = point.rows().get(Setup.E);
      var best = point.rows().get(point.best());
      text.append(
          String.format(
              Locale.ROOT,
              "| %,d | %s%% | %s | %s (%s) | %s | %s | %s |\n",
              point.customers(),
              Range.rounded(point.failingPercent(), 1),
              orka.p99OfAll(),
              Range.rounded(best.p99OfAll().median(), 1),
              point.best(),
              orka.p50OfAll(),
              Range.rounded(best.p50OfAll().median(), 1),
              point.undecided() ? "can’t be said" : point.helped() ? "yes" : "no"));
    }
    text.append(
        """

        **Every newly failing customer costs at least one failed run on the consumer thread, also with ORKA.** Until that run ends, every customer of the partition waits. At the hold limit, the run is repeated every second until there is room.\
        """);
    if (first.settings().failureDelaySeconds() > 0) {
      int customers = points.getLast().customers();
      int threads = first.settings().consumerThreads();
      text.append(
          String.format(
              Locale.ROOT,
              " Here, %,d failing customer%s on %d consumer threads add up to at least about %s s for each thread, if all of them fail.",
              customers,
              customers == 1 ? "" : "s",
              threads,
              Range.rounded(
                  (double) customers * first.settings().failureDelaySeconds() / threads, 1)));
    }
    text.append("\n");
    for (var point : points) {
      text.append(
          String.format(
              Locale.ROOT,
              "\n## %,d failing customer%s\n\n%s",
              point.customers(),
              point.customers() == 1 ? "" : "s",
              Report.TABLE_HEAD));
      point.rows().values().forEach(row -> text.append(row.markdown()));
      text.append(limit(first.settings().partitions(), point.rows().get(Setup.E).runs()));
    }
    text.append(
        """

        - Delays are those of the healthy customers. Dropped, out of order, unfinished and repeats are per million measured events of both groups. Dropped and unfinished events have no delay in the tables above.
        - A partition stops when an event needs holding and the partition is at its limit. It goes on once there is room for that event, and the next one can stop it again. The runs count the line that ORKA logs at the start of every stop. It names only the first reason, so a stop that began for another reason and then met the limit is counted under the other reason.
        """);
    Files.writeString(
        folder.resolve("report.md"),
        text.append(
            Report.promises(results.stream().filter(run -> run.setup() == Setup.E).toList())));
  }

  /**
   * The first number counts, also if ORKA helps again with a larger one. It has no full stop,
   * because the sentence goes on with the customers it is true for.
   */
  private static String verdict(int customers, List<Point> points) {
    var decided = points.stream().filter(point -> !point.undecided()).toList();
    var undecided = numbers(points.stream().filter(Point::undecided));
    if (decided.isEmpty()) {
      return "These runs can’t say from how many failing customers on ORKA no longer helps, because too many healthy events didn’t finish in any setup";
    }
    var rest =
        undecided.isEmpty()
            ? ""
            : ", and it can’t be said for "
                + undecided
                + ", where too many healthy events didn’t finish in any setup";
    var notHelped = decided.stream().filter(point -> !point.helped()).findFirst();
    if (notHelped.isEmpty()) {
      return String.format(
              Locale.ROOT,
              "ORKA helped with every number of failing customers up to %,d of %,d, so the point where it no longer helps wasn’t reached",
              decided.getLast().customers(),
              customers)
          + rest;
    }
    int from = notHelped.get().customers();
    var again =
        numbers(decided.stream().filter(point -> point.customers() > from && point.helped()));
    return String.format(
            Locale.ROOT,
            "From %,d failing customer%s of %,d on, ORKA no longer helped%s",
            from,
            from == 1 ? "" : "s",
            customers,
            again.isEmpty() ? "" : ", although it did again at " + again)
        + rest;
  }

  private static String mixed(List<Point> points) {
    return points.stream()
        .filter(Point::mixed)
        .map(point -> {
          var orka = point.rows().get(Setup.E);
          var best = point.rows().get(point.best());
          var p99 = pair(orka.p99OfAll(), best.p99OfAll());
          var p50 = pair(orka.p50OfAll(), best.p50OfAll());
          return String.format(
              Locale.ROOT,
              "; but at %,d, only the %s is better with ORKA (%s with %s), and the %s is worse (%s)",
              point.customers(),
              point.helped() ? "p99" : "median",
              point.helped() ? p99 : p50,
              point.best(),
              point.helped() ? "median" : "p99",
              point.helped() ? p50 : p99);
        })
        .collect(Collectors.joining());
  }

  private static String pair(Range orka, Range other) {
    return Range.rounded(orka.median(), 1)
        + " ms against "
        + Range.rounded(other.median(), 1)
        + " ms";
  }

  private static String numbers(Stream<Point> points) {
    return points
        .map(point -> String.format(Locale.ROOT, "%,d", point.customers()))
        .collect(Collectors.joining(" and "));
  }

  private static String limit(int partitions, List<Outcome> runs) {
    var stops = runs.stream().map(run -> run.holds().fallbacks()).toList();
    return String.format(
        Locale.ROOT,
        "\nE reached its hold limit of %,d in %d of %d runs. Times a partition stopped there, by run: %s (on %s of %d partitions). Stops for another reason: %d.\n",
        runs.getFirst().holds().maxHeldPerPartition(),
        stops.stream().filter(stop -> stop.atLimit() > 0).count(),
        stops.size(),
        stops.stream()
            .map(stop -> String.format(Locale.ROOT, "%,d", stop.atLimit()))
            .collect(Collectors.joining(", ")),
        stops.stream().map(stop -> "" + stop.partitionsAtLimit()).collect(Collectors.joining(", ")),
        partitions,
        stops.stream().mapToLong(FallbackLog.Summary::others).sum());
  }

  private static List<Point> points(List<Result> results) {
    var first = results.getFirst().settings();
    var runs = new TreeMap<Integer, Map<Setup, List<Outcome>>>();
    for (var result : results) {
      int customers = result.settings().failingCustomers();
      if (!result.settings().equals(first.with(Map.of("failingCustomers", "" + customers)))) {
        throw new IllegalArgumentException(
            "Expected runs that differ only in the setup and the number of failing customers.");
      }
      if (result.outcome().failing().counts().failedRuns() == 0) {
        throw new IllegalArgumentException("No failure observed for " + result.setup());
      }
      runs.computeIfAbsent(customers, unused -> new EnumMap<>(Setup.class))
          .merge(result.setup(), List.of(result.outcome()), Report::joined);
    }
    int rounds = runs.firstEntry().getValue().values().iterator().next().size();
    for (var setups : runs.values()) {
      if (!setups.keySet().equals(LimitRuns.SETUPS)
          || setups.values().stream().anyMatch(outcomes -> outcomes.size() != rounds)) {
        throw new IllegalArgumentException(
            "Every number of failing customers needs the same number of runs of every setup.");
      }
    }
    return runs.entrySet().stream()
        .map(entry -> {
          var rows = new EnumMap<Setup, Row>(Setup.class);
          entry
              .getValue()
              .forEach((setup, outcomes) ->
                  rows.put(setup, new Row(first.firstFailingCustomer(), setup, outcomes)));
          return new Point(entry.getKey(), rows);
        })
        .toList();
  }
}
