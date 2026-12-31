package io.github.ap3008.orka.core.internal;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.DoubleSupplier;
import org.jspecify.annotations.Nullable;

/**
 * When a failed event is retried, when ORKA stops retrying it, and how many events a partition may
 * hold. Immutable, so listeners and threads can share it.
 */
public final class RetrySettings {

  private static final double RANDOM_PART = 0.2;
  private static final Duration LONGEST_DELAY = Duration.ofDays(365);

  private final Duration initialDelay;
  private final Duration maxDelay;
  private final int maxAttempts;
  private final int maxHeldPerPartition;
  private final DoubleSupplier random;

  /**
   * @param initialDelay the wait after an event's first failure, above 0
   * @param maxDelay the longest wait before the random part is added, at least {@code initialDelay}
   *     and at most 365 days, because a wait of centuries can't be computed or stored
   * @param maxAttempts how many failures of one event are recorded before its key needs attention,
   *     counting its first run; 1 or more
   * @param maxHeldPerPartition how many events one partition may hold (ADR 0010); 1 or more
   * @throws IllegalArgumentException if a value is not allowed
   */
  public RetrySettings(
      Duration initialDelay, Duration maxDelay, int maxAttempts, int maxHeldPerPartition) {
    this(
        initialDelay,
        maxDelay,
        maxAttempts,
        maxHeldPerPartition,
        () -> ThreadLocalRandom.current().nextDouble(-1, 1));
  }

  /**
   * For tests.
   *
   * @param random from -1, for 20% less, to 1, for 20% more
   */
  RetrySettings(
      Duration initialDelay,
      Duration maxDelay,
      int maxAttempts,
      int maxHeldPerPartition,
      DoubleSupplier random) {
    if (initialDelay.isNegative() || initialDelay.isZero()) {
      throw new IllegalArgumentException("initialDelay must be above 0, but is " + initialDelay);
    }
    if (maxDelay.compareTo(initialDelay) < 0) {
      throw new IllegalArgumentException(
          "maxDelay must be at least initialDelay (" + initialDelay + "), but is " + maxDelay);
    }
    if (maxDelay.compareTo(LONGEST_DELAY) > 0) {
      throw new IllegalArgumentException("maxDelay must be at most 365 days, but is " + maxDelay);
    }
    if (maxAttempts < 1) {
      throw new IllegalArgumentException("maxAttempts must be 1 or more, but is " + maxAttempts);
    }
    if (maxHeldPerPartition < 1) {
      throw new IllegalArgumentException(
          "maxHeldPerPartition must be 1 or more, but is " + maxHeldPerPartition);
    }
    this.initialDelay = initialDelay;
    this.maxDelay = maxDelay;
    this.maxAttempts = maxAttempts;
    this.maxHeldPerPartition = maxHeldPerPartition;
    this.random = random;
  }

  public int maxHeldPerPartition() {
    return maxHeldPerPartition;
  }

  /**
   * How long to wait before an event runs again. The random part keeps keys that failed together
   * from being retried together.
   *
   * @param attempts how many times the event has failed, 1 or more
   * @return null if it has used up its attempts, so that its key needs attention
   */
  @Nullable Duration delayAfter(int attempts) {
    if (attempts >= maxAttempts) {
      return null;
    }
    var delay = initialDelay;
    for (int i = 1; i < attempts && delay.compareTo(maxDelay) < 0; i++) {
      delay = delay.compareTo(maxDelay.minus(delay)) < 0 ? delay.multipliedBy(2) : maxDelay;
    }
    return delay.plusNanos((long) (delay.toNanos() * RANDOM_PART * random.getAsDouble()));
  }
}
