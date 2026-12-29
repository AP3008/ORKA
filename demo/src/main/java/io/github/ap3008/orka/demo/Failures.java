package io.github.ap3008.orka.demo;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.springframework.stereotype.Component;

/** Makes chosen customers fail for a chosen time window. */
@Component
public class Failures {

  private record Window(String customer, Instant from, Instant until, Duration delay) {}

  private final List<Window> windows = new CopyOnWriteArrayList<>();

  /**
   * Fails every handler run for the customer that starts in the window.
   *
   * @param from the first moment that fails
   * @param until the first moment that no longer fails
   * @param delay how long a run takes before it fails, zero to fail at once
   */
  public void add(String customer, Instant from, Instant until, Duration delay) {
    windows.add(new Window(customer, from, until, delay));
  }

  /** Ends the customer's failures now, whatever windows were chosen. */
  public void end(String customer) {
    windows.removeIf(window -> window.customer().equals(customer));
  }

  void failIfChosen(String customer, Instant startTime) throws InterruptedException {
    for (var window : windows) {
      if (window.customer().equals(customer)
          && !startTime.isBefore(window.from())
          && startTime.isBefore(window.until())) {
        Thread.sleep(window.delay());
        throw new IllegalStateException("Chosen failure for " + customer);
      }
    }
  }
}
