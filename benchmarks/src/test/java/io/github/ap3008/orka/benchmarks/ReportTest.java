package io.github.ap3008.orka.benchmarks;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class ReportTest {
  @TempDir Path folder;

  @Test
  void healthyPercentilesAndBothGroupsCountsPerMillionExcludeWarmUp() throws Exception {
    for (int rank : List.of(1, 100)) {
      write(rank, 30);
      write(rank, 10);
      write(rank, 20);
    }
    Report.write(folder);
    var table = Files.readString(folder.resolve("report.md"));
    assertTrue(
        table.contains(
            "| C | 20 [10–30] | 40 [20–60] | 60 [30–90] | 100000 [100000–100000] | 200000 [200000–200000] | 0 [0–0] | 300000 [300000–300000] |"),
        table);
    var chart = Files.readString(folder.resolve("report.svg"));
    assertTrue(chart.contains(">40 [20–60]</text>"));
    assertTrue(chart.contains(">200000 [200000–200000]</text>"));
    assertTrue(chart.contains("G2"));
    assertTrue(table.contains("50% of A’s maximum of 200 events/s"));
    assertTrue(table.contains("Out of order"));
    assertTrue(table.contains("p99 (ms)"));
  }

  @Test
  void evenMedianAveragesTheTwoMiddleRunsAndRequiresBothRanks() throws Exception {
    write(1, 10);
    write(1, 15);
    assertThrows(IllegalArgumentException.class, () -> Report.write(folder));
    write(100, 10);
    write(100, 15);
    Report.write(folder);
    assertTrue(
        Files.readString(folder.resolve("report.md"))
            .contains("| C | 12.5 [10–15] | 25 [20–30] |"));
  }

  @Test
  void refusesAComparisonThatNeverExercisedTheFailure() throws Exception {
    write(1, 10);
    var file = write(100, 10);
    var json = Result.JSON.readTree(file);
    ((tools.jackson.databind.node.ObjectNode) json.at("/outcome/failing/counts"))
        .put("failedRuns", 0);
    Result.JSON.writeValue(file, json);
    assertThrows(IllegalArgumentException.class, () -> Report.write(folder));
  }

  @Test
  void reportsMissingHealthySamplesWithoutHidingUnfinishedEvents() throws Exception {
    write(1, 10);
    var file = write(100, 10);
    var json = Result.JSON.readTree(file);
    var healthy = (tools.jackson.databind.node.ObjectNode) json.at("/outcome/healthy");
    healthy.putObject("delayMicros");
    healthy
        .putObject("counts")
        .put("sent", 7)
        .put("unfinished", 7)
        .put("handled", 0)
        .put("failedRuns", 0)
        .put("repeats", 0)
        .put("outOfOrder", 0)
        .put("dropped", 0);
    Result.JSON.writeValue(file, json);
    Report.write(folder);
    var table = Files.readString(folder.resolve("report.md"));
    assertTrue(table.contains("| C | n/a | n/a | n/a |"));
    assertTrue(table.contains("700000 [700000–700000]"));
  }

  @Test
  void reportsTheSampledLimitAndAccountsForUnfinishedEventsAtEachRank() throws Exception {
    for (int rank : List.of(1, 100)) {
      var file = write(rank, 10);
      var json = (tools.jackson.databind.node.ObjectNode) Result.JSON.readTree(file);
      json.put("setup", "E");
      var outcome = (tools.jackson.databind.node.ObjectNode) json.get("outcome");
      outcome
          .putObject("holds")
          .put("maxHeldPerPartition", 10)
          .put("peakHeld", rank == 1 ? 10 : 3)
          .put("held", 1)
          .put("pending", 0)
          .put("lost", 0);
      ((tools.jackson.databind.node.ObjectNode) outcome.at("/failing/counts"))
          .put("dropped", 0)
          .put("unfinished", 1);
      Result.JSON.writeValue(file, json);
    }
    Report.write(folder);
    var table = Files.readString(folder.resolve("report.md"));
    assertTrue(table.contains("reached the limit in 1 of 1 runs"));
    assertTrue(table.contains("reached the limit in 0 of 1 runs"));
    assertTrue(table.contains("1 held, 0 pending in Kafka, 0 lost"));
  }

  /** The reports of earlier trials must still come out of their own files. */
  @Test
  void readsFilesFromBeforeB4() throws Exception {
    for (int rank : List.of(1, 100)) {
      var file = write(rank, 10);
      var json = Result.JSON.readTree(file);
      ((tools.jackson.databind.node.ObjectNode) json.get("settings")).remove("failUntilHeld");
      Result.JSON.writeValue(file, json);
    }

    Report.write(folder);
    assertTrue(Files.exists(folder.resolve("report.md")));
  }

  /** A smoke run has no search, and any other run without one is refused. */
  @ParameterizedTest
  @CsvSource({"smoke,true", "trial,false"})
  void onlySmokeNeedsNoMaximum(String size, boolean accepted) throws Exception {
    for (int rank : List.of(1, 100)) {
      var file = write(rank, 10);
      var json = (tools.jackson.databind.node.ObjectNode) Result.JSON.readTree(file);
      json.put("size", size);
      json.putNull("halfOfMaximum");
      json.set(
          "settings",
          Result.JSON.valueToTree(
              Settings.of(size)
                  .with(Map.of("firstFailingCustomer", "" + rank, "eventsPerSecond", "100"))));
      Result.JSON.writeValue(file, json);
    }
    if (accepted) {
      Report.write(folder);
      assertTrue(Files.readString(folder.resolve("report.md")).contains("100 events/s. Median"));
    } else {
      assertThrows(IllegalArgumentException.class, () -> Report.write(folder));
    }
  }

  @ParameterizedTest
  @CsvSource({
    "commit,id,def",
    "commit,uncommittedChanges,true",
    "machine,cpu,other",
    "root,size,full",
    "settings,eventsPerSecond,1",
    "settings,failureDelaySeconds,1"
  })
  void refusesMixedOrDirtyResults(String parent, String field, String value) throws Exception {
    write(1, 10);
    var file = write(100, 10);
    var json = Result.JSON.readTree(file);
    var node =
        (tools.jackson.databind.node.ObjectNode) (parent.equals("root") ? json : json.get(parent));
    node.put(field, value);
    Result.JSON.writeValue(file, json);
    assertThrows(IllegalArgumentException.class, () -> Report.write(folder));
  }

  private Path write(int rank, int delay) throws Exception {
    var settings =
        Settings.of("trial")
            .with(Map.of("firstFailingCustomer", "" + rank, "eventsPerSecond", "100"));
    var healthy =
        new Group(
            new Counts(7, 7, 0, 0, 1, 0, 0),
            new Delays(1000L * delay, 2000L * delay, 3000L * delay, ""));
    var failing = new Group(new Counts(3, 2, 1, 0, 2, 2, 10), new Delays(500L, 600L, 700L, ""));
    var outcome =
        new Outcome(
            null,
            0,
            false,
            new Counts(100, 100, 0, 0, 0, 0, 0),
            healthy,
            failing,
            null,
            null,
            null);
    return new Result(
            "trial",
            Setup.C,
            Instant.ofEpochSecond(rank * 100L + delay),
            new Commit("abc", false),
            new Machine("cpu", 2, 100, "os", "arch", 50, List.of()),
            null,
            settings,
            new HalfOfMaximum("a.json", 200, 100),
            Map.of(),
            Map.of(),
            outcome,
            null,
            null)
        .write(folder);
  }
}
