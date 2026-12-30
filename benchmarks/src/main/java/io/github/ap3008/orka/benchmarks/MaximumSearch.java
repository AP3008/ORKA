package io.github.ap3008.orka.benchmarks;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Finds the highest load that a setup sustains.
 *
 * <p>Every step is a run of its own with new containers and nothing failing. Unless the caller
 * chooses otherwise, it measures one minute after half a minute of warm-up. A load is
 * <b>sustained</b> if all its events were sent and handled, and 99% of the measured ones, of both
 * groups of customers, were handled within a second of their scheduled time. An overloaded setup
 * falls further behind all the time, so its delays pass a second within the minute even if the load
 * is only a few percent too high.
 *
 * <p>The search doubles the load until a step isn't sustained, and then halves the distance between
 * the highest sustained and the lowest unsustained load, until they are at most 5% apart. The
 * maximum is the highest sustained load, so it is a load that really ran. One bad step, for example
 * on a machine that does something else too, can make the result too low, but not too high.
 */
final class MaximumSearch {

  private static final long LONGEST_P99_MICROS = Duration.ofSeconds(1).toMillis() * 1_000;

  /** Each step is shorter than a comparison run, because there are many. */
  static final Map<String, String> SETTINGS =
      Map.of(
          "eventsPerSecond", "500",
          "warmUpSeconds", "30",
          "measuredSeconds", "60",
          "drainLimitSeconds", "30");

  /** Runs one load. */
  interface Load {
    Outcome run(int eventsPerSecond) throws Exception;
  }

  record Step(int eventsPerSecond, boolean sustained, Outcome outcome) {}

  record Maximum(int eventsPerSecond, List<Step> steps) {}

  private MaximumSearch() {}

  static Maximum find(int firstLoad, Load load) throws Exception {
    var steps = new ArrayList<Step>();
    int sustained = 0;
    int next = firstLoad;
    while (isSustained(next, load, steps)) {
      sustained = next;
      next = Math.multiplyExact(next, 2);
    }
    int unsustained = next;
    while (unsustained - sustained > Math.max(1, unsustained / 20)) {
      int middle = sustained + (unsustained - sustained) / 2;
      if (isSustained(middle, load, steps)) {
        sustained = middle;
      } else {
        unsustained = middle;
      }
    }
    if (sustained == 0) {
      throw new IllegalStateException("The setup doesn't sustain even one event per second.");
    }
    return new Maximum(sustained, steps);
  }

  private static boolean isSustained(int eventsPerSecond, Load load, List<Step> steps)
      throws Exception {
    var outcome = load.run(eventsPerSecond);
    var step = new Step(eventsPerSecond, isSustained(outcome), outcome);
    steps.add(step);
    return step.sustained();
  }

  static boolean isSustained(Outcome outcome) {
    var healthy = outcome.healthy().delayMicros().p99();
    var failing = outcome.failing().delayMicros().p99();
    return !outcome.gaveUp()
        && outcome.failedSends() == 0
        && outcome.warmUp().dropped() == 0
        && outcome.healthy().counts().dropped() == 0
        && outcome.failing().counts().dropped() == 0
        && healthy != null
        && healthy <= LONGEST_P99_MICROS
        && (failing == null || failing <= LONGEST_P99_MICROS);
  }
}
