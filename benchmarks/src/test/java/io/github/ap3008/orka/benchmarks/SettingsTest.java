package io.github.ap3008.orka.benchmarks;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SettingsTest {

  /** Compares what reaches the sender, so a setting that differs between the setups shows up. */
  @Test
  void everySetupIsSentTheSameEventsAtTheSameTimes() throws Exception {
    var baseline = sentTo(Setup.A);

    assertEquals(1_000, baseline.size());
    for (var setup : Setup.values()) {
      assertEquals(baseline, sentTo(setup), setup.toString());
    }
  }

  private static List<String> sentTo(Setup setup) throws Exception {
    var sent = new ArrayList<String>();
    var start = Instant.EPOCH;
    Schedule.send(
        Benchmark.settings("smoke", setup, false, Map.of()).traffic(),
        start,
        () -> start,
        wait -> {},
        new Measurement(Set.of()),
        (event, scheduled) -> {
          sent.add(scheduled + " " + event);
          return CompletableFuture.completedFuture(null);
        });
    return sent;
  }

  /** Every setup but A also gets the same failures. */
  @Test
  void setupsDifferOnlyInTheirRetrySettings() {
    var settings = Benchmark.settings("full", Setup.E, false, Map.of("eventsPerSecond", "100"));
    var shared = Runner.applicationSettings(Setup.E, settings);
    for (var setup : Setup.values()) {
      if (setup != Setup.A) {
        assertEquals(
            settings, Benchmark.settings("full", setup, false, Map.of("eventsPerSecond", "100")));
      }
      var own = new HashMap<>(Runner.applicationSettings(setup, settings));
      own.keySet().removeIf(name -> name.startsWith("demo." + setup.demoSetup + "."));
      own.put("demo.setup", "orka");
      assertEquals(shared, own);
    }
  }

  @Test
  void setupsHaveTheNamesOfTheTicket() {
    assertEquals(
        List.of("A", "B-growing", "B-fixed", "C", "D", "E"),
        Stream.of(Setup.values()).map(Setup::toString).toList());
    assertEquals(Setup.B_GROWING, Setup.of("B-growing"));
    assertThrows(IllegalArgumentException.class, () -> Setup.of("B"));
  }

  /** Otherwise D would drop events, which the longer waits of the others don't do. */
  @ParameterizedTest
  @ValueSource(ints = {0, 2, 60, 123, 124, 183, 184, 300})
  void retryTopicsOutlastTheFailure(int failureSeconds) {
    var settings = Settings.of("full").with(Map.of("failureStartSeconds", "0"));
    settings = settings.with(Map.of("failureSeconds", "" + failureSeconds));

    var attempts =
        Integer.parseInt(
            Runner.applicationSettings(Setup.D, settings).get("demo.retry-topic.attempts"));

    var waits = new ArrayList<>(List.of(1, 2, 4, 8, 16, 32));
    while (waits.size() < attempts - 1) {
      waits.add(60);
    }
    assertTrue(waits.stream().mapToInt(Integer::intValue).sum() >= failureSeconds);
  }

  /** The sizes from the ticket. Only a smoke run may be this small. */
  @Test
  void sizesHaveTheirPromisedTraffic() {
    var smoke = Settings.of("smoke");
    var full = Settings.of("full");

    assertEquals(100, smoke.customers());
    assertEquals(3, smoke.partitions());
    assertEquals(10, smoke.warmUpSeconds() + smoke.measuredSeconds());
    assertEquals(10_000, full.customers());
    assertEquals(12, full.partitions());
    assertEquals(120, full.warmUpSeconds());
    assertEquals(300, full.measuredSeconds());
    assertEquals(900, full.drainLimitSeconds());
    assertThrows(IllegalArgumentException.class, () -> Settings.of("huge"));
  }

  @Test
  void trialLeavesTimeForRecoveryAndMeasuresTheSameRanksInEverySetup() {
    for (var setup : Setup.values()) {
      var trial =
          Benchmark.settings(
              "trial",
              setup,
              false,
              Map.of("firstFailingCustomer", "100", "failingCustomers", "2"));
      assertEquals(60, trial.warmUpSeconds());
      assertEquals(120, trial.measuredSeconds());
      assertEquals(600, trial.drainLimitSeconds());
      assertEquals(30, trial.failureStartSeconds());
      assertEquals(setup == Setup.A ? 0 : 60, trial.failureSeconds());
      assertEquals(List.of("customer-100", "customer-101"), trial.namesOfFailingCustomers());
    }
    assertRefused("firstFailingCustomer", "0", "rank");
    assertRefused("firstFailingCustomer", "101", "100 customers");
  }

  @Test
  void anySettingCanBeChanged() {
    var changed = Settings.of("smoke").with(Map.of("failingCustomers", "10", "seed", "7"));

    assertEquals(10, changed.failingCustomers());
    assertEquals(7, changed.seed());
    assertEquals(100, changed.customers());
  }

  /** Otherwise A's healthy customers would include the busiest one, and E's wouldn't. */
  @Test
  void nothingFailsInAButTheSameCustomersAreMeasuredApart() {
    var a = Benchmark.settings("full", Setup.A, false, Map.of("failingCustomers", "10"));
    var e = Benchmark.settings("full", Setup.E, false, Map.of("failingCustomers", "10"));

    assertEquals(0, a.failureSeconds());
    assertEquals(60, e.failureSeconds());
    assertEquals(e.namesOfFailingCustomers(), a.namesOfFailingCustomers());
  }

  @ParameterizedTest
  @ValueSource(strings = {"smoke", "trial", "full"})
  void aSearchHasShortStepsWithoutFailures(String size) {
    var search = Benchmark.settings(size, Setup.E, true, Map.of("eventsPerSecond", "800"));

    assertEquals(0, search.failureSeconds());
    assertEquals(60, search.measuredSeconds());
    assertEquals(800, search.eventsPerSecond());
    assertEquals(Settings.of(size).customers(), search.customers());
  }

  /** Otherwise one setup would catch up on more than the other, or on failures. */
  @ParameterizedTest
  @ValueSource(strings = {"smoke", "trial", "full"})
  void bothSetupsOfACostRunGetTheSameTrafficWithoutFailures(String size) {
    var load = Map.of("eventsPerSecond", "100");
    var changes = new HashMap<>(load);
    changes.putAll(Benchmark.catchUpSettings(size));
    var a = Benchmark.settings(size, Setup.A, false, changes);

    assertEquals(a, Benchmark.settings(size, Setup.E, false, changes));
    assertEquals(0, a.failureSeconds());
    assertEquals(List.of(), a.namesOfFailingCustomers());
  }

  /** Otherwise B4 would measure the fallback, and the other scenarios wouldn't measure ORKA. */
  @Test
  void onlyTheRunsOfB4RaiseTheHoldLimit() {
    var limit = "demo.orka.max-held-per-partition";
    for (var size : List.of("smoke", "trial", "full")) {
      assertFalse(Runner.applicationSettings(Setup.E, Settings.of(size)).containsKey(limit));
      for (var changes : RecoveryRuns.changes(size)) {
        var settings = Settings.of(size).with(parsed(changes));
        assertEquals("50000", Runner.applicationSettings(Setup.E, settings).get(limit));
      }
    }
  }

  /** The length of the failure decides the retry delays, so it must not differ between shapes. */
  @ParameterizedTest
  @ValueSource(strings = {"smoke", "trial", "full"})
  void bothShapesOfB4GetAboutTheSameShareOfTheEvents(String size) {
    for (int i = 0; i < 4; i += 2) {
      var one = Settings.of(size).with(parsed(RecoveryRuns.changes(size).get(i)));
      var many = Settings.of(size).with(parsed(RecoveryRuns.changes(size).get(i + 1)));
      assertEquals(one.failUntilHeld(), many.failUntilHeld());
      assertEquals(one.measuredSeconds(), many.measuredSeconds());
      assertEquals(weight(one), weight(many), 0.05 * weight(one));
    }
  }

  /** In the traffic, a customer's share is 1 / rank. */
  private static double weight(Settings settings) {
    return IntStream.range(0, settings.failingCustomers())
        .mapToDouble(i -> 1.0 / (settings.firstFailingCustomer() + i))
        .sum();
  }

  private static Map<String, String> parsed(List<String> changes) {
    return changes.stream()
        .map(change -> change.split("=", 2))
        .collect(Collectors.toMap(parts -> parts[0], parts -> parts[1]));
  }

  /** A machine that gets slower must not always slow the same setup. */
  @Test
  void costRunsTakeTurnsInTheOrderAEEA() {
    assertEquals(List.of(Setup.A, Setup.E), CostRuns.pair(0));
    assertEquals(List.of(Setup.E, Setup.A), CostRuns.pair(1));
    assertEquals(List.of(Setup.A, Setup.E), CostRuns.pair(2));
  }

  @Test
  void refusesSettingsThatCouldNotBeMeasured() {
    assertAll(
        () -> assertRefused("failingCustomer", "1", "Unknown setting: failingCustomer."),
        () -> assertRefused("failingCustomers", "101", "There are only 100 customers."),
        () -> assertRefused("failureSeconds", "9", "must end within the measured time"),
        () -> assertRefused("eventsPerSecond", "-1", "can't be negative"));
  }

  private static void assertRefused(String name, String value, String reason) {
    var refusal =
        assertThrows(RuntimeException.class, () -> Settings.of("smoke").with(Map.of(name, value)));
    assertTrue(refusal.getMessage().contains(reason));
  }
}
