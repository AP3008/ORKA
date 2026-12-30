package io.github.ap3008.orka.benchmarks;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.MathContext;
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
  private Report() {}

  private record Range(double median, double low, double high) {
    static Range of(DoubleStream values) {
      var sorted = values.sorted().toArray();
      int n = sorted.length;
      return new Range((sorted[(n - 1) / 2] + sorted[n / 2]) / 2, sorted[0], sorted[n - 1]);
    }

    private static String number(double value) {
      return BigDecimal.valueOf(value)
          .round(new MathContext(9))
          .stripTrailingZeros()
          .toPlainString();
    }

    @Override
    public String toString() {
      return number(median) + " [" + number(low) + "–" + number(high) + "]";
    }
  }

  private record Row(int rank, Setup setup, List<Outcome> runs) {
    Range delay(Function<Delays, Long> percentile) {
      return Range.of(
          runs.stream().mapToDouble(run -> percentile.apply(run.healthy().delayMicros())));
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
              }));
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
          || (rank != 1 && rank != 100)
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
    for (int rank : List.of(1, 100)) {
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
    var title =
        first.size().equals("trial")
            ? "trial run on a shared machine, not a headline result"
            : first.size();
    var table = new StringBuilder("# Healthy customer delay — " + title + "\n\n");
    table
        .append("Commit `")
        .append(first.commit().id())
        .append("`, ")
        .append(first.settings().eventsPerSecond())
        .append(" events/s, failure delay ")
        .append(first.settings().failureDelaySeconds())
        .append(
            " s. Median [min–max] across runs. Delays in µs, counts per million measured events across both groups.\n\n");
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
                "| Setup | p50 | p99 | Max | dropped | outOfOrder | unfinished | repeats |\n|---|---|---|---|---|---|---|---|\n");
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
    }
    table.append(
        """

        Dropped and unfinished events have no delay sample. D and E cannot distinguish loss from slow handling.
        Events behind a dropped event do not count as out of order, understating G2 violations for C.
        A excludes the same customer but has no failure. B and D have no jitter, E has ±20%%.
        D uses the same concurrency per topic across 9 topics sharing one pool of %d connections.
        Whether E reached its hold limit or stopped a partition is unknown (fallback metrics unavailable).

        ![Healthy p99](report.svg)
        """
            .formatted(first.settings().connectionPool()));
    Files.writeString(folder.resolve("report.md"), table);
    Files.writeString(folder.resolve("report.svg"), chart(title, rows));
  }

  private static String chart(String title, List<Row> rows) {
    var svg =
        new StringBuilder(
            """
            <svg xmlns="http://www.w3.org/2000/svg" width="1250" height="%d" font-family="sans-serif" font-size="14" fill="#172943">
            <rect width="100%%" height="100%%" fill="white"/>
            <text x="15" y="24">%s</text>
            <text x="15" y="52">Rank / setup</text><text x="160" y="52">Median healthy p99 (µs, linear)</text>
            <text x="590" y="52">Dropped / million [range]</text><text x="915" y="52">Unfinished / million [range]</text>
            """
                .formatted(70 + rows.size() * 32, title));
    double max =
        rows.stream().mapToDouble(row -> row.delay(Delays::p99).median()).max().orElseThrow();
    int y = 84;
    for (var row : rows) {
      double p99 = row.delay(Delays::p99).median();
      long width = Math.round(300 * p99 / Math.max(1, max));
      svg.append(
          """
          <text x="15" y="%d">%d / %s</text><rect x="160" y="%d" width="%d" height="16" fill="#176688"/>
          <text x="%d" y="%d">%s</text><text x="590" y="%d">%s</text><text x="915" y="%d">%s</text>
          """
              .formatted(
                  y,
                  row.rank(),
                  row.setup(),
                  y - 13,
                  width,
                  168 + width,
                  y,
                  Range.number(p99),
                  y,
                  row.rate(Counts::dropped),
                  y,
                  row.rate(Counts::unfinished)));
      y += 32;
    }
    return svg.append("</svg>\n").toString();
  }
}
