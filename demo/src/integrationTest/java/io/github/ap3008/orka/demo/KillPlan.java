package io.github.ap3008.orka.demo;

import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.SplittableRandom;
import java.util.stream.Stream;

/**
 * Everything about a {@link RandomKillsTest} that comes from its seed: the traffic, which handler
 * runs fail, and which app is killed when. How the two apps interleave is up to the machine, so the
 * same seed never repeats a run exactly.
 */
record KillPlan(long seed) {

  private static final long LONGEST_WAIT_MILLIS = 5_000;

  /**
   * One kill.
   *
   * @param instance which of the two apps, 0 or 1
   * @param after how long after both apps work again
   */
  record Kill(int instance, Duration after) {}

  List<Kill> kills(int count) {
    var random = new Random(seed);
    return Stream.generate(() ->
            new Kill(random.nextInt(2), Duration.ofMillis(random.nextLong(LONGEST_WAIT_MILLIS))))
        .limit(count)
        .toList();
  }

  /** Lasts longer than the test may take, so that it never runs dry. */
  Traffic traffic() {
    return new Traffic(50, 20, Duration.ofHours(2), seed);
  }

  /** Whether a run fails, which one in ten does. */
  boolean fails(PaymentEvent event, int earlierRuns) {
    var id = event.eventId().getMostSignificantBits();
    return new SplittableRandom(seed ^ id ^ earlierRuns).nextInt(10) == 0;
  }
}
