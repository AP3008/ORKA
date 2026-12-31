package io.github.ap3008.orka.benchmarks;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Set;
import org.HdrHistogram.Histogram;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The search for a setup's maximum, with a fake setup that can take a known load. */
class MaximumSearchTest {

  @ParameterizedTest
  @ValueSource(ints = {3, 37, 499, 500, 3_210, 40_000})
  void findsTheHighestLoadWithinFivePercent(int capacity) throws Exception {
    var maximum = MaximumSearch.find(500, load -> outcome(load <= capacity ? 5 : 5_000, 0, false));

    var found = maximum.eventsPerSecond();
    assertTrue(found <= capacity);
    assertTrue(found >= Math.floor(capacity * 0.95));
    assertTrue(
        maximum.steps().stream()
            .anyMatch(step -> step.sustained() && step.eventsPerSecond() == found));
    assertTrue(maximum.steps().stream().anyMatch(step -> !step.sustained()));
  }

  @Test
  void refusesASetupThatSustainsNothing() {
    assertThrows(
        IllegalStateException.class,
        () -> MaximumSearch.find(500, load -> outcome(5_000, 0, false)));
  }

  @Test
  void loadIsSustainedOnlyIfEverythingWasHandledInTime() {
    assertTrue(MaximumSearch.isSustained(outcome(999, 0, false)));
    assertFalse(MaximumSearch.isSustained(outcome(1_010, 0, false)));
    assertFalse(MaximumSearch.isSustained(outcome(5, 1, false)));
    assertFalse(MaximumSearch.isSustained(outcome(5, 0, true)));
    assertFalse(MaximumSearch.isSustained(outcome(5, 0, false, 1)));
    assertFalse(MaximumSearch.isSustained(new Measurement(Set.of()).outcome(false)));
  }

  private static Outcome outcome(long delayMillis, long failedSends, boolean gaveUp) {
    return outcome(delayMillis, failedSends, gaveUp, 0);
  }

  private static Outcome outcome(long delayMillis, long failedSends, boolean gaveUp, long dropped) {
    var histogram = new Histogram(3);
    histogram.recordValue(delayMillis * 1_000);
    var counts = new Counts(1 + dropped, 1, dropped, 0, 0, 0, 0);
    var delays = Delays.of(histogram);
    var none = new Group(new Counts(0, 0, 0, 0, 0, 0, 0), Delays.of(new Histogram(3)));
    return new Outcome(
        delays, failedSends, gaveUp, counts, new Group(counts, delays), none, null, null, null);
  }
}
