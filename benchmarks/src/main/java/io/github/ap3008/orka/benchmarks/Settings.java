package io.github.ap3008.orka.benchmarks;

import io.github.ap3008.orka.demo.Traffic;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import tools.jackson.databind.node.ObjectNode;

/**
 * What can be chosen for a run. Every setup gets the same.
 *
 * @param customers how many there are. Customer 1 gets the most events (see {@link Traffic}).
 * @param connectionPool the most database connections of the app
 * @param eventsPerSecond the load, or 0 if it still has to be chosen
 * @param failingCustomers how many customers fail, starting at firstFailingCustomer. They are
 *     measured apart from the healthy ones, also if {@code failureSeconds} is 0.
 * @param failureStartSeconds when they start to fail, counted from the end of the warm-up
 * @param failureSeconds how long they fail, unless {@code failUntilHeld} is set
 * @param failUntilHeld how many held events end the failure, for B4, or 0
 * @param failureDelaySeconds how long a run takes before it fails, 0 to fail at once
 * @param drainLimitSeconds how long the runner waits for unfinished events after the last was sent
 */
record Settings(
    int customers,
    int partitions,
    int consumerThreads,
    int connectionPool,
    int eventsPerSecond,
    int warmUpSeconds,
    int measuredSeconds,
    int firstFailingCustomer,
    int failingCustomers,
    int failureStartSeconds,
    int failureSeconds,
    int failUntilHeld,
    int failureDelaySeconds,
    int drainLimitSeconds,
    long seed) {

  Settings {
    if (eventsPerSecond < 0) {
      throw new IllegalArgumentException("eventsPerSecond can't be negative.");
    }
    if (firstFailingCustomer < 1 || failingCustomers < 0) {
      throw new IllegalArgumentException("Use a positive rank and a nonnegative customer count.");
    }
    if (firstFailingCustomer - 1 > customers - failingCustomers) {
      throw new IllegalArgumentException("There are only " + customers + " customers.");
    }
    if (failingCustomers > 0 && failureStartSeconds + failureSeconds > measuredSeconds) {
      throw new IllegalArgumentException("The failure must end within the measured time.");
    }
  }

  /** Returns the settings of a size. Only {@code smoke} may run on a laptop. */
  static Settings of(String size) {
    return switch (size) {
      case "smoke" ->
          of("full")
              .with(
                  Map.of(
                      "customers", "100",
                      "partitions", "3",
                      "consumerThreads", "3",
                      "eventsPerSecond", "100",
                      "warmUpSeconds", "2",
                      "measuredSeconds", "8",
                      "failureStartSeconds", "2",
                      "failureSeconds", "2",
                      "drainLimitSeconds", "60"));
      case "trial" ->
          of("full")
              .with(
                  Map.of(
                      "warmUpSeconds",
                      "60",
                      "measuredSeconds",
                      "120",
                      "failureStartSeconds",
                      "30",
                      "drainLimitSeconds",
                      "600"));
      case "full" -> new Settings(10_000, 12, 12, 20, 0, 120, 300, 1, 1, 60, 60, 0, 0, 900, 1);
      default -> throw new IllegalArgumentException("Unknown size: " + size);
    };
  }

  /** Returns a copy with other values for the settings with these names, all changed at once. */
  Settings with(Map<String, String> changes) {
    ObjectNode settings = Result.JSON.valueToTree(this);
    changes.forEach((name, value) -> {
      if (!settings.has(name)) {
        throw new IllegalArgumentException(
            "Unknown setting: " + name + ". There are: " + settings.propertyNames());
      }
      settings.put(name, Long.parseLong(value));
    });
    return Result.JSON.treeToValue(settings, Settings.class);
  }

  Duration warmUp() {
    return Duration.ofSeconds(warmUpSeconds);
  }

  Traffic traffic() {
    var duration = Duration.ofSeconds(warmUpSeconds + measuredSeconds);
    return new Traffic(customers, eventsPerSecond, duration, seed);
  }

  List<String> namesOfFailingCustomers() {
    return IntStream.range(0, failingCustomers)
        .mapToObj(i -> "customer-" + (firstFailingCustomer + i))
        .toList();
  }
}
