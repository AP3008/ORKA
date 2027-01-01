package io.github.ap3008.orka.benchmarks;

import java.util.ArrayList;
import java.util.List;

/** B4: how long ORKA (E) takes to clear its held events. */
final class RecoveryRuns {

  private RecoveryRuns() {}

  static Scenario of(String folder, String size) {
    var runs = new ArrayList<PlannedRun>();
    for (int i = 0; i < Scenario.rounds(size, 1, 3, 5); i++) {
      for (var changes : changes(size)) {
        runs.add(PlannedRun.of(Mode.COMPARISON, size, Setup.E, changes));
      }
    }
    return new Scenario(folder, runs, RecoveryReport::write);
  }

  /**
   * One run each. Customer 10 alone gets about as many events as the customers of the other shape
   * together, so the failure lasts as long in both, and so do the retry delays at its end. The
   * busiest customer gets ten times as many, which may be more than one worker can retry.
   */
  static List<List<String>> changes(String size) {
    var smoke = size.equals("smoke");
    var oneCustomer = List.of("firstFailingCustomer=10", "failingCustomers=1");
    var manyCustomers =
        smoke
            ? List.of("firstFailingCustomer=91", "failingCustomers=10")
            : List.of("firstFailingCustomer=951", "failingCustomers=100");
    var few =
        smoke
            ? List.of("failUntilHeld=20", "measuredSeconds=15", "eventsPerSecond=500")
            : List.of("failUntilHeld=1000");
    var many =
        smoke
            ? List.of("failUntilHeld=100", "measuredSeconds=45", "eventsPerSecond=500")
            : List.of("failUntilHeld=10000", "measuredSeconds=480");
    var all = new ArrayList<List<String>>();
    for (var held : List.of(few, many)) {
      for (var customers : List.of(oneCustomer, manyCustomers)) {
        var changes = new ArrayList<>(customers);
        changes.addAll(held);
        all.add(changes);
      }
    }
    return all;
  }
}
