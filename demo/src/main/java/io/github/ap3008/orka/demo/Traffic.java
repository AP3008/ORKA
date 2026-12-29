package io.github.ap3008.orka.demo;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.UUID;

/**
 * Settings that fully decide a list of events. Customers are named {@code customer-1}, {@code
 * customer-2} and so on, from the busiest to the quietest (Zipf, exponent 1.0).
 */
public record Traffic(int customers, int eventsPerSecond, Duration duration, long seed) {

  /** Returns the events in sending order. The same settings always give the same events. */
  public List<PaymentEvent> events() {
    var cumulativeWeights = new double[customers];
    var totalWeight = 0.0;
    for (int i = 0; i < customers; i++) {
      totalWeight += 1.0 / (i + 1);
      cumulativeWeights[i] = totalWeight;
    }

    var random = new Random(seed);
    var sequenceNumbers = new long[customers];
    var count = Math.toIntExact(eventsPerSecond * duration.toMillis() / 1000);
    var events = new ArrayList<PaymentEvent>(count);
    for (int i = 0; i < count; i++) {
      var found = Arrays.binarySearch(cumulativeWeights, random.nextDouble() * totalWeight);
      var customer = found < 0 ? -found - 1 : found;
      events.add(
          new PaymentEvent(
              new UUID(random.nextLong(), random.nextLong()),
              "customer-" + (customer + 1),
              BigDecimal.valueOf(random.nextInt(1, 100_001), 2),
              ++sequenceNumbers[customer]));
    }
    return events;
  }
}
