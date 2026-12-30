package io.github.ap3008.orka.spring.internal;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * ORKA's settings for the whole application. Editors show these texts as they are, without Javadoc
 * tags.
 *
 * @param migrate Whether ORKA creates and updates its tables when the application starts, which it
 *     does by default. They live in a schema of their own, 'orka'. If false, ORKA only checks that
 *     they are there and new enough, and you create and update them with the SQL files in ORKA's
 *     jar. Use that if the application's database user may not create tables.
 * @param skippedRetention How long ORKA keeps the contents of an event after an operator has
 *     skipped it. Above 0, at most 36500 days, and 7 days by default. Until then, a skip that was a
 *     mistake can be undone by hand. Afterwards the key, the value, the headers and the error text
 *     are wiped within about an hour, and only the position and who skipped it, when and why stay.
 *     A longer time keeps customer data for longer.
 */
@ConfigurationProperties("orka")
record OrkaProperties(
    @DefaultValue("true") boolean migrate, @DefaultValue("7d") Duration skippedRetention) {

  private static final Duration LONGEST_RETENTION = Duration.ofDays(36_500);

  /** PostgreSQL can't go back by millions of years, so the clean-up would fail each time. */
  OrkaProperties {
    if (skippedRetention.isNegative()
        || skippedRetention.isZero()
        || skippedRetention.compareTo(LONGEST_RETENTION) > 0) {
      throw new IllegalArgumentException(
          "orka.skipped-retention must be above 0 and at most 36500 days, but is "
              + skippedRetention);
    }
  }
}
