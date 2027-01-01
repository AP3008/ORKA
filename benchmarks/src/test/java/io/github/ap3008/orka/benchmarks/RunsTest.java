package io.github.ap3008.orka.benchmarks;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Starts no benchmark: a small file stands for the result of a run. */
class RunsTest {

  @TempDir Path folder;
  private final List<String> started = new ArrayList<>();
  private final List<String> reports = new ArrayList<>();

  /** Stands for a run that is killed: it leaves a half file and never returns. */
  private static final class Killed extends RuntimeException {}

  @Test
  void aKilledRunStartsAgainAndNoFinishedRunDoes() throws Exception {
    assertThrows(Killed.class, () -> runs(this::killedInTheThirdRun).run(scenarios()));
    assertEquals(List.of("find-maximum", "catch-up A", "catch-up E"), started);
    assertEquals(Set.of("search/001-A.json", "B3/001-A.json"), results());
    var finished = Files.getLastModifiedTime(folder.resolve("B3/001-A.json"));

    started.clear();
    runs(this::succeed).run(scenarios());
    assertEquals(List.of("catch-up E", "steady A", "B6"), started);
    assertEquals(
        Set.of(
            "search/001-A.json",
            "B3/001-A.json",
            "B3/002-E.json",
            "B3/003-A.json",
            "B6/E.json",
            "B6/D.json"),
        results());
    assertEquals(finished, Files.getLastModifiedTime(folder.resolve("B3/001-A.json")));
    assertEquals(List.of("B3", "B6"), reports);

    started.clear();
    runs(this::succeed).run(scenarios());
    assertEquals(List.of(), started);
  }

  @Test
  void aHalfFileDoesNotCountAsDone() throws Exception {
    runs(this::succeed).run(scenarios());
    Files.writeString(folder.resolve("B3/002-E.json"), "{\"size\": ");
    Files.writeString(folder.resolve("B6/D.json"), "");

    started.clear();
    runs(this::succeed).run(scenarios());
    assertEquals(List.of("catch-up E", "B6"), started);
    assertEquals("{}", Files.readString(folder.resolve("B3/002-E.json")));
  }

  /** A run in which E broke G1 or G2 must not be repeated until it is green. */
  @Test
  void aRunThatFailedWithAResultIsKeptAndNeverRepeatedSilently() throws Exception {
    Runs.Starter failing =
        arguments -> {
          succeed(arguments);
          return started.size() == 3 ? 1 : 0;
        };
    var failure = assertThrows(IllegalStateException.class, () -> runs(failing).run(scenarios()));
    assertTrue(failure.getMessage().contains("B3-002-E.json"), failure.getMessage());
    assertEquals(Set.of("search/001-A.json", "B3/001-A.json", "failed/B3-002-E.json"), results());

    started.clear();
    assertThrows(IllegalStateException.class, () -> runs(this::succeed).run(scenarios()));
    assertEquals(List.of(), started);

    Files.move(folder.resolve("failed"), folder.resolve("failed-1"));
    runs(this::succeed).run(scenarios());
    assertEquals(List.of("catch-up E", "steady A", "B6"), started);
    assertTrue(Files.exists(folder.resolve("failed-1/B3-002-E.json")));
  }

  /** Nobody can tell whether it was about to fail. */
  @Test
  void aRunThatWasKilledAfterItsResultIsNotRepeatedSilentlyEither() throws Exception {
    Runs.Starter killedAtTheEnd =
        arguments -> {
          succeed(arguments);
          throw new Killed();
        };
    assertThrows(Killed.class, () -> runs(killedAtTheEnd).run(scenarios()));
    started.clear();
    assertThrows(IllegalStateException.class, () -> runs(this::succeed).run(scenarios()));
    assertEquals(List.of(), started);
    assertEquals(Set.of("failed/search-001-A.json"), results());
  }

  @Test
  void aRunThatFailedWithoutAResultStartsAgain() throws Exception {
    assertThrows(IllegalStateException.class, () -> runs(arguments -> 1).run(scenarios()));
    runs(this::succeed).run(scenarios());
    assertEquals(List.of("find-maximum", "catch-up A", "catch-up E", "steady A", "B6"), started);
  }

  /** Every later run is hours of work, and a report can be written again from the files. */
  @Test
  void aReportThatFailsDoesNotStopTheLaterRuns() {
    var scenarios = new ArrayList<>(scenarios());
    var b3 = scenarios.get(1);
    scenarios.set(
        1,
        new Scenario(
            b3.folder(),
            b3.runs(),
            files -> {
              throw new IllegalArgumentException("Not comparable.");
            }));
    assertThrows(IllegalStateException.class, () -> runs(this::succeed).run(scenarios));
    assertEquals(List.of("B6"), reports);
  }

  @Test
  void everyRunUnderLoadGetsTheSameMaximum() throws Exception {
    var all = new ArrayList<List<String>>();
    runs(
            arguments -> {
              all.add(arguments);
              return succeed(arguments);
            })
        .run(scenarios());
    var maximum = "maximum=" + folder.resolve("search/001-A.json");
    assertEquals(
        List.of(false, true, true, true, false),
        all.stream().map(arguments -> arguments.contains(maximum)).toList());
  }

  @Test
  void theEstimateCoversOnlyWhatIsMissing() {
    var steady = PlannedRun.of(Mode.STEADY, "full", Setup.A, List.of());
    var recovery = PlannedRun.of(Mode.COMPARISON, "full", Setup.E, List.of("measuredSeconds=480"));
    assertEquals(
        "2 runs are missing. Expected time: 0 h 17 min, and 0 h 47 min if every run needs its whole"
            + " drain limit.",
        Runs.estimate(List.of(steady, recovery)));
    assertEquals(Duration.ofSeconds(440), steady.expected());
  }

  /** The issue asks for 5 runs per setup, and B6 has one unit of 100 kills for each setup. */
  @Test
  void allHasEveryRunOfTheHeadlineNumbers() {
    var all = Scenario.all("full");
    assertEquals(
        List.of("B1-B2-0:60", "B1-B2-1:60", "B3:41", "B4:20", "B6:1", "B5-0:100", "B5-1:100"),
        all.stream().map(it -> it.folder() + ":" + it.runs().size()).toList());
    var hours =
        all.stream()
            .flatMap(it -> it.runs().stream())
            .map(PlannedRun::expected)
            .reduce(Duration.ZERO, Duration::plus)
            .toHours();
    assertEquals(45, hours);
  }

  @Test
  void theComparisonRunsEverySetupWithRank1AndThenWithRank100() {
    var runs = ComparisonRuns.of("", "trial", 1, List.of(Setup.A, Setup.E)).runs();
    assertEquals(12, runs.size());
    assertEquals(
        List.of(
            "trial A firstFailingCustomer=1 failureDelaySeconds=1",
            "trial E firstFailingCustomer=1 failureDelaySeconds=1",
            "trial A firstFailingCustomer=100 failureDelaySeconds=1",
            "trial E firstFailingCustomer=100 failureDelaySeconds=1"),
        runs.subList(0, 4).stream().map(run -> String.join(" ", run.arguments())).toList());
    assertThrows(
        IllegalArgumentException.class,
        () -> ComparisonRuns.of("", "trial", 1, List.of(Setup.A, Setup.A)));
  }

  private List<Scenario> scenarios() {
    return List.of(
        Scenario.search("full"),
        new Scenario(
            "B3",
            List.of(
                PlannedRun.of(Mode.CATCH_UP, "full", Setup.A, List.of()),
                PlannedRun.of(Mode.CATCH_UP, "full", Setup.E, List.of()),
                PlannedRun.of(Mode.STEADY, "full", Setup.A, List.of())),
            files -> reports.add("B3")),
        new Scenario("B6", List.of(PlannedRun.kills("full")), files -> reports.add("B6")));
  }

  private Runs runs(Runs.Starter starter) {
    return new Runs(folder, starter);
  }

  private int killedInTheThirdRun(List<String> arguments) throws IOException {
    if (started.size() == 2) {
      note(arguments);
      Files.writeString(Files.createDirectories(target(arguments)).resolve("E.json"), "{\"si");
      throw new Killed();
    }
    return succeed(arguments);
  }

  /** Like the real process, it only writes into the folder that it is given. */
  private int succeed(List<String> arguments) throws IOException {
    note(arguments);
    var target = Files.createDirectories(target(arguments));
    assertFalse(Files.exists(target.resolve("E.json")), "The half file is still there.");
    if (arguments.contains("B6")) {
      var unit = Files.createDirectories(target.resolve("2027-full-B6"));
      Files.writeString(unit.resolve("E.json"), "{}");
      Files.writeString(unit.resolve("D.json"), "{}");
    } else {
      Files.writeString(target.resolve("2027-full.json"), "{}");
    }
    return 0;
  }

  private void note(List<String> arguments) {
    started.add(
        switch (arguments.getFirst()) {
          case "full" -> arguments.get(1);
          case "find-maximum" -> "find-maximum";
          default -> arguments.getFirst() + " " + arguments.get(2);
        });
  }

  private static Path target(List<String> arguments) {
    return arguments.stream()
        .filter(argument -> argument.startsWith("folder="))
        .map(argument -> Path.of(argument.substring("folder=".length())))
        .findFirst()
        .orElseThrow();
  }

  private Set<String> results() throws IOException {
    try (var files = Files.walk(folder)) {
      return files
          .filter(file -> file.toString().endsWith(".json"))
          .map(file -> folder.relativize(file).toString())
          .filter(file -> !file.startsWith("unfinished"))
          .collect(Collectors.toSet());
    }
  }
}
