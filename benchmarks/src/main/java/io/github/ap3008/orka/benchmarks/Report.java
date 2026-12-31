package io.github.ap3008.orka.benchmarks;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.ToLongFunction;
import java.util.stream.DoubleStream;

final class Report {
  private static final List<Integer> RANKS = List.of(1, 100);

  private Report() {}

  private record Range(double median, double low, double high, int decimals) {
    static Range of(DoubleStream values, int decimals) {
      var sorted = values.sorted().toArray();
      int n = sorted.length;
      return new Range(
          (sorted[(n - 1) / 2] + sorted[n / 2]) / 2, sorted[0], sorted[n - 1], decimals);
    }

    private String number(double value) {
      if (value > 0 && value < (decimals == 0 ? 0.5 : 0.05)) return decimals == 0 ? "＜1" : "＜0.1";
      return BigDecimal.valueOf(value)
          .setScale(decimals, RoundingMode.HALF_UP)
          .stripTrailingZeros()
          .toPlainString();
    }

    @Override
    public String toString() {
      if (Double.isNaN(median)) return "n/a";
      return number(median) + " [" + number(low) + "–" + number(high) + "]";
    }
  }

  private record Row(int rank, Setup setup, List<Outcome> runs) {
    Range delay(Function<Delays, Long> percentile) {
      if (runs.stream().anyMatch(run -> run.healthy().counts().handled() == 0)) {
        return new Range(Double.NaN, Double.NaN, Double.NaN, 1);
      }
      return Range.of(
          runs.stream().mapToDouble(run -> percentile.apply(run.healthy().delayMicros()) / 1000.0),
          1);
    }

    Range rate(ToLongFunction<Counts> count) {
      return Range.of(
          runs.stream()
              .mapToDouble(run -> {
                var h = run.healthy().counts();
                var f = run.failing().counts();
                return 1_000_000.0
                    * (count.applyAsLong(h) + count.applyAsLong(f))
                    / (h.sent() + f.sent());
              }),
          0);
    }
  }

  static void write(Path folder) throws IOException {
    List<Result> results;
    try (var files = Files.list(folder)) {
      results =
          files
              .filter(file -> file.toString().endsWith(".json"))
              .map(file -> Result.JSON.readValue(file, Result.class))
              .toList();
    }
    if (results.isEmpty()) throw new IllegalArgumentException("No comparison files.");
    var first = results.getFirst();
    var rows = rows(results);
    var title =
        first.size().equals("trial")
            ? "trial run on a shared machine, not a headline result"
            : first.size();
    var load =
        first.settings().eventsPerSecond()
            + " events/s (50% of A’s maximum of "
            + first.halfOfMaximum().maximumEventsPerSecond()
            + " events/s found in the same job, rounded down).";
    title +=
        " — "
            + (first.settings().failureDelaySeconds() == 0
                ? "instant failures"
                : "failures after 1 s");
    Files.writeString(folder.resolve("report.md"), markdown(title, load, first, rows));
    Files.writeString(folder.resolve("report.svg"), chart(title + " — " + load, rows));
  }

  private static List<Row> rows(List<Result> results) {
    var first = results.getFirst();
    var setups = EnumSet.noneOf(Setup.class);

    for (var result : results) {
      var settings = result.settings();
      var rank = settings.firstFailingCustomer();
      var expected =
          Benchmark.settings(
              first.size(),
              result.setup(),
              false,
              Map.of(
                  "eventsPerSecond", "" + first.settings().eventsPerSecond(),
                  "failureDelaySeconds", "" + first.settings().failureDelaySeconds(),
                  "firstFailingCustomer", "" + rank));
      if (result.commit().uncommittedChanges()
          || !result.commit().equals(first.commit())
          || !result.machine().equals(first.machine())
          || !result.size().equals(first.size())
          || !settings.equals(expected)
          || !RANKS.contains(rank)
          || result.halfOfMaximum() == null
          || !result.halfOfMaximum().equals(first.halfOfMaximum())
          || result.halfOfMaximum().eventsPerSecond() != settings.eventsPerSecond()
          || result.halfOfMaximum().maximumEventsPerSecond() / 2 != settings.eventsPerSecond()
          || (settings.failureDelaySeconds() != 0 && settings.failureDelaySeconds() != 1)
          || result.outcome() == null) {
        throw new IllegalArgumentException(
            "Expected clean runs from one commit, machine, size, load and failure scenario.");
      }
      if (result.setup() != Setup.A && result.outcome().failing().counts().failedRuns() == 0) {
        throw new IllegalArgumentException(
            "No failure observed for " + result.setup() + " at rank " + rank);
      }
      setups.add(result.setup());
    }
    var rows = new ArrayList<Row>();
    for (int rank : RANKS) {
      for (var setup : setups) {
        var runs =
            results.stream()
                .filter(r -> r.settings().firstFailingCustomer() == rank && r.setup() == setup)
                .map(Result::outcome)
                .toList();
        if (runs.isEmpty() || (!rows.isEmpty() && runs.size() != rows.getFirst().runs().size())) {
          throw new IllegalArgumentException(
              "Each setup needs the same number of runs at both ranks.");
        }
        rows.add(new Row(rank, setup, runs));
      }
    }
    return rows;
  }

  private static String markdown(String title, String load, Result first, List<Row> rows) {
    var table = new StringBuilder("# Healthy customer delay — " + title + "\n\n");
    table
        .append("Commit `")
        .append(first.commit().id())
        .append("`, ")
        .append(load)
        .append(
            " Median [min–max] across runs. Counts per million measured events across both groups. Overlapping ranges do not establish a speed advantage.\n");
    for (var row : rows) {
      if (row.setup() == rows.getFirst().setup()) {
        table
            .append("\n## Rank ")
            .append(row.rank())
            .append(row.rank() == 1 ? " (busiest)" : " (medium)")
            .append(", ")
            .append(row.runs().size())
            .append(" runs per setup\n\n")
            .append(
                "| Setup | p50 (ms) | p99 (ms) | Maximum (ms) | Dropped | Out of order | Unfinished | Repeats |\n|---|---|---|---|---|---|---|---|\n");
      }
      table.append(
          "| %s | %s | %s | %s | %s | %s | %s | %s |\n"
              .formatted(
                  row.setup(),
                  row.delay(Delays::p50),
                  row.delay(Delays::p99),
                  row.delay(Delays::maximum),
                  row.rate(Counts::dropped),
                  row.rate(Counts::outOfOrder),
                  row.rate(Counts::unfinished),
                  row.rate(Counts::repeats)));
      if (row.setup() == Setup.E) {
        var samples = row.runs().stream().map(Outcome::holds).toList();
        int limit = samples.getFirst().maxHeldPerPartition();
        if (samples.stream().anyMatch(sample -> sample.maxHeldPerPartition() != limit)) {
          throw new IllegalArgumentException("Different hold limits.");
        }
        table.append(
            "\nE sampled up to %d held events per partition (limit %d) and reached the limit in %d of %d runs. Unfinished across all runs including warm-up: %d held, %d pending in Kafka, %d lost.\n"
                .formatted(
                    samples.stream().mapToInt(HoldSamples.Summary::peakHeld).max().orElseThrow(),
                    limit,
                    samples.stream().filter(sample -> sample.peakHeld() >= limit).count(),
                    samples.size(),
                    samples.stream().mapToLong(HoldSamples.Summary::held).sum(),
                    samples.stream().mapToLong(HoldSamples.Summary::pending).sum(),
                    samples.stream().mapToLong(HoldSamples.Summary::lost).sum()));
      }
    }
    table.append(
        """

        Dropped and unfinished events have no delay sample. A run with no healthy successes makes delays n/a. D cannot distinguish loss from slow handling.
        Events behind a dropped event do not count as out of order, understating G2 violations for C.
        A excludes the same customer but has no failure. B and D have no jitter, E has ±20%%.
        D uses the same concurrency per topic across 9 topics sharing one pool of %d connections.
        E samples every two seconds and can miss brief peaks.

        ![Healthy p99](report.svg)
        """
            .formatted(first.settings().connectionPool()));
    return table.toString();
  }

  private static String chart(String title, List<Row> rows) {
    var svg =
        new StringBuilder(
            """
            <svg xmlns="http://www.w3.org/2000/svg" width="1570" height="%d" font-family="sans-serif" font-size="14" fill="#172943">
            <rect width="100%%" height="100%%" fill="white"/>
            <text x="15" y="24">%s</text>
            <text x="15" y="52">Rank / setup</text><text x="160" y="52">Median healthy p99 (ms, linear) [range]</text>
            <text x="590" y="52">Dropped / million [range]</text><text x="915" y="52">Out of order / million [range]</text><text x="1240" y="52">Unfinished / million [range]</text>
            """
                .formatted(120 + rows.size() * 32, title));
    double max =
        rows.stream()
            .mapToDouble(row -> row.delay(Delays::p99).median())
            .filter(Double::isFinite)
            .max()
            .orElse(0);
    int y = 84;
    for (var row : rows) {
      double p99 = row.delay(Delays::p99).median();
      long width = Math.round(175 * p99 / Math.max(1, max));
      svg.append(
          """
          <text x="15" y="%d">%d / %s</text><rect x="160" y="%d" width="%d" height="16" fill="#176688"/>
          <text x="%d" y="%d">%s</text><text x="590" y="%d">%s</text><text x="915" y="%d">%s</text><text x="1240" y="%d">%s</text>
          """
              .formatted(
                  y,
                  row.rank(),
                  row.setup(),
                  y - 13,
                  width,
                  168 + width,
                  y,
                  row.delay(Delays::p99),
                  y,
                  row.rate(Counts::dropped),
                  y,
                  row.rate(Counts::outOfOrder),
                  y,
                  row.rate(Counts::unfinished)));
      y += 32;
    }
    return svg.append(
            """
            <text x="15" y="%d">Events behind dropped events are excluded from out-of-order counts, understating G2 violations. D cannot distinguish loss from slow handling.</text>
            <text x="15" y="%d">D shares one pool across 9 topics with separate consumers. See the table for E’s sampled hold limits. Missing events have no delay sample.</text>
            </svg>
            """
                .formatted(y, y + 24))
        .toString();
  }
}
