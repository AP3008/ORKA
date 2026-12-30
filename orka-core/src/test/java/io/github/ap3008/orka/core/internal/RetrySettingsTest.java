package io.github.ap3008.orka.core.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.HashSet;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class RetrySettingsTest {

  private static final Duration SECOND = Duration.ofSeconds(1);
  private static final Duration MINUTE = Duration.ofSeconds(60);
  private static final Duration YEAR = Duration.ofDays(365);

  @Test
  void waitsDoubleUpToTheLongestOne() {
    var settings = new RetrySettings(SECOND, MINUTE, 100, 10_000, () -> 0);

    var waits = IntStream.rangeClosed(1, 99).mapToObj(settings::delayAfter).toList();

    assertEquals(
        IntStream.of(1, 2, 4, 8, 16, 32, 60, 60).mapToObj(Duration::ofSeconds).toList(),
        waits.subList(0, 8));
    assertEquals(Duration.ofSeconds(5_643), waits.stream().reduce(Duration.ZERO, Duration::plus));
    assertNull(settings.delayAfter(100));
    assertNull(settings.delayAfter(101));
  }

  @Test
  void randomPartIsAtMost20PercentEitherWay() {
    var settings = new RetrySettings(SECOND, MINUTE, 100, 10_000);
    var waits = new HashSet<Duration>();
    for (int i = 0; i < 10_000; i++) {
      var wait = settings.delayAfter(7);
      assertWithin20Percent(60, wait);
      waits.add(wait);
    }

    assertTrue(waits.stream().anyMatch(wait -> wait.compareTo(MINUTE) < 0));
    assertTrue(waits.stream().anyMatch(wait -> wait.compareTo(MINUTE) > 0));
    assertEquals(
        Duration.ofSeconds(72),
        new RetrySettings(SECOND, MINUTE, 100, 10_000, () -> 1).delayAfter(7));
    assertEquals(
        Duration.ofSeconds(48),
        new RetrySettings(SECOND, MINUTE, 100, 10_000, () -> -1).delayAfter(7));
  }

  /**
   * G3: a failure whose wait can't be computed could never be held, so its partition would stop.
   */
  @Test
  void longestDelayIs365Days() {
    assertEquals(YEAR, new RetrySettings(SECOND, YEAR, 100, 1, () -> 0).delayAfter(99));
    assertRefused(
        "maxDelay must be at most 365 days, but is PT8760H0.000000001S",
        SECOND,
        YEAR.plusNanos(1),
        100,
        1);
  }

  @Test
  void valuesThatAreNotAllowedAreNamed() {
    assertRefused("initialDelay must be above 0, but is PT0S", Duration.ZERO, MINUTE, 100, 1);
    assertRefused("initialDelay must be above 0, but is PT-1S", SECOND.negated(), MINUTE, 100, 1);
    assertRefused(
        "maxDelay must be at least initialDelay (PT1M), but is PT59.999S",
        MINUTE,
        MINUTE.minusMillis(1),
        100,
        1);
    assertRefused("maxAttempts must be 1 or more, but is 0", SECOND, MINUTE, 0, 1);
    assertRefused("maxHeldPerPartition must be 1 or more, but is 0", SECOND, MINUTE, 100, 0);
    assertNull(new RetrySettings(SECOND, SECOND, 1, 1).delayAfter(1));
  }

  private static void assertRefused(
      String message,
      Duration initialDelay,
      Duration maxDelay,
      int maxAttempts,
      int maxHeldPerPartition) {
    var refused =
        assertThrows(
            IllegalArgumentException.class,
            () -> new RetrySettings(initialDelay, maxDelay, maxAttempts, maxHeldPerPartition));
    assertEquals(message, refused.getMessage());
  }

  private static void assertWithin20Percent(int seconds, Duration wait) {
    assertTrue(wait.compareTo(Duration.ofMillis(seconds * 800L)) >= 0, wait::toString);
    assertTrue(wait.compareTo(Duration.ofMillis(seconds * 1_200L)) <= 0, wait::toString);
  }
}
