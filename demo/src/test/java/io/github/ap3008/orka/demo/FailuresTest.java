package io.github.ap3008.orka.demo;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class FailuresTest {

  private static final Instant FROM = Instant.parse("2026-01-01T00:00:00Z");
  private static final Instant UNTIL = FROM.plusSeconds(3);

  private final Failures failures = new Failures();

  @Test
  void onlyTheChosenCustomerFailsAndOnlyInTheWindow() {
    failures.add("sam", FROM, UNTIL, Duration.ZERO);

    assertDoesNotThrow(() -> failures.failIfChosen("sam", FROM.minusMillis(1)));
    assertThrows(IllegalStateException.class, () -> failures.failIfChosen("sam", FROM));
    assertDoesNotThrow(() -> failures.failIfChosen("sam", UNTIL));
    assertDoesNotThrow(() -> failures.failIfChosen("priya", FROM));
  }

  @Test
  void endStopsOnlyThatCustomersFailures() {
    failures.add("sam", FROM, UNTIL, Duration.ZERO);
    failures.add("priya", FROM, UNTIL, Duration.ZERO);

    failures.end("sam");

    assertDoesNotThrow(() -> failures.failIfChosen("sam", FROM));
    assertThrows(IllegalStateException.class, () -> failures.failIfChosen("priya", FROM));
  }

  @Test
  void failsAfterTheDelay() {
    failures.add("sam", FROM, UNTIL, Duration.ofSeconds(1));

    var start = System.nanoTime();
    assertThrows(IllegalStateException.class, () -> failures.failIfChosen("sam", FROM));
    assertTrue(System.nanoTime() - start >= 1_000_000_000L);
  }
}
