package io.github.ap3008.orka.core.internal;

import java.time.Duration;
import java.util.function.DoubleSupplier;

/** Lets tests outside this package choose the random part of the waits. */
public final class SeededRetrySettings {

  private SeededRetrySettings() {}

  /** See {@link RetrySettings} for the parameters. The hold limit is the default one. */
  public static RetrySettings of(
      Duration initialDelay, Duration maxDelay, int maxAttempts, DoubleSupplier random) {
    return new RetrySettings(initialDelay, maxDelay, maxAttempts, 10_000, random);
  }
}
