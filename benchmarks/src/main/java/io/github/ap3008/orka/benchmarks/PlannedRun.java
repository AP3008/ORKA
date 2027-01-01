package io.github.ap3008.orka.benchmarks;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * One process of a {@link Scenario}.
 *
 * @param setup null for B6, whose process runs two setups and writes a folder instead of a file
 * @param underLoad whether it gets half of A's maximum, except in {@code smoke}
 * @param expected what it took in the trials on GitHub, with the traffic of its own size
 * @param drainLimit how much longer it can take if its events don't finish
 */
record PlannedRun(
    List<String> arguments,
    Setup setup,
    boolean underLoad,
    Duration expected,
    Duration drainLimit) {

  /** Containers, the app's start and the usual drain, on average over all setups. */
  private static final int OVERHEAD_SECONDS = 20;

  /**
   * @param changes settings as on the command line, for example {@code failingCustomers=10}
   */
  static PlannedRun of(Mode mode, String size, Setup setup, List<String> changes) {
    var arguments = new ArrayList<String>();
    if (mode != Mode.COMPARISON) {
      arguments.add(mode.word);
    }
    arguments.addAll(List.of(size, setup.toString()));
    arguments.addAll(changes);
    Map<String, String> changed =
        changes.stream()
            .map(change -> change.split("=", 2))
            .collect(Collectors.toMap(change -> change[0], change -> change[1]));
    var settings = Benchmark.settings(size, setup, mode == Mode.FIND_MAXIMUM, changed);
    var seconds =
        switch (mode) {
          case FIND_MAXIMUM -> 1_000;
          case CATCH_UP -> 120;
          case EVENT_COSTS -> 60;
          case COMPARISON, STEADY ->
              settings.warmUpSeconds() + settings.measuredSeconds() + OVERHEAD_SECONDS;
        };
    var drains = mode != Mode.FIND_MAXIMUM && mode != Mode.EVENT_COSTS;
    return new PlannedRun(
        List.copyOf(arguments),
        setup,
        drains,
        Duration.ofSeconds(seconds),
        Duration.ofSeconds(drains ? settings.drainLimitSeconds() : 0));
  }

  /** B6 is one unit, because its report needs both setups from one commit and machine. */
  static PlannedRun kills(String size) {
    return new PlannedRun(
        List.of(size, "B6"),
        null,
        false,
        Duration.ofMinutes(size.equals("smoke") ? 3 : 31),
        Duration.ofMinutes(10));
  }
}
