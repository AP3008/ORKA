package io.github.ap3008.orka.benchmarks;

import io.github.ap3008.orka.demo.PaymentEvent;
import io.github.ap3008.orka.demo.Traffic;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiFunction;

/** Sends traffic at times that are fixed in advance. */
final class Schedule {

  /** Waits for the given time, or not at all if it is negative. */
  interface Sleeper {
    void sleep(Duration wait) throws InterruptedException;
  }

  private Schedule() {}

  /**
   * Sends every event of the traffic, evenly spread over its duration. If something holds it up, it
   * sends the late events at once and never moves or leaves out one.
   *
   * @param sender sends one event with its scheduled time. The result completes once Kafka has it.
   */
  static void send(
      Traffic traffic,
      Instant start,
      InstantSource clock,
      Sleeper sleeper,
      Measurement measurement,
      BiFunction<PaymentEvent, Instant, CompletableFuture<?>> sender)
      throws InterruptedException {
    var events = traffic.stream().iterator();
    for (long i = 0; events.hasNext(); i++) {
      var event = events.next();
      var scheduled = start.plusNanos(i * 1_000_000_000L / traffic.eventsPerSecond());
      sleeper.sleep(Duration.between(clock.instant(), scheduled));
      measurement.sent(event, scheduled, clock.instant());
      try {
        var unused =
            sender
                .apply(event, scheduled)
                .whenComplete((result, failure) -> {
                  if (failure != null) {
                    measurement.sendFailed();
                  }
                });
      } catch (RuntimeException e) {
        measurement.sendFailed();
      }
    }
  }
}
