package io.github.ap3008.orka.demo;

import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.SplittableRandom;
import java.util.stream.Stream;

/**
 * Everything about {@link RandomKills} that comes from its seed: the traffic, which handler runs
 * fail, and which app is killed when. How the two apps interleave is up to the machine, so the same
 * seed never repeats a run exactly.
 */
public record KillPlan(long seed) {

  /** Less than this passes between the moment both apps work again and the next kill. */
  public static final long LONGEST_WAIT_MILLIS = 5_000;

  /** One handler run in this many fails. */
  public static final int RUNS_PER_FAILURE = 10;

  /**
   * One kill.
   *
   * @param app which of the two apps, 0 or 1
   * @param after how long after both apps work again
   */
  record Kill(int app, Duration after) {}

  List<Kill> kills(int count) {
    var random = new Random(seed);
    return Stream.generate(() ->
            new Kill(random.nextInt(2), Duration.ofMillis(random.nextLong(LONGEST_WAIT_MILLIS))))
        .limit(count)
        .toList();
  }

  /** Lasts longer than a run may take, so that it never runs dry. */
  public Traffic traffic() {
    return new Traffic(50, 20, Duration.ofHours(2), seed);
  }

  /** Whether a run fails. */
  boolean fails(PaymentEvent event, int earlierRuns) {
    var id = event.eventId().getMostSignificantBits();
    return new SplittableRandom(seed ^ id ^ earlierRuns).nextInt(RUNS_PER_FAILURE) == 0;
  }
}
