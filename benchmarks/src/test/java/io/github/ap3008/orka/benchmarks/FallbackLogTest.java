package io.github.ap3008.orka.benchmarks;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.apache.commons.logging.LogFactory;
import org.junit.jupiter.api.Test;

/** Reads the line that ORKA logs once at the start of each fallback. */
class FallbackLogTest {

  private static final String LINE =
      "ORKA could not finish the event at position %d of payments-%d, because of a %s. It waits one"
          + " second before trying again.";

  @Test
  void countsStopsAtTheHoldLimitApartFromOthers() {
    var log = FallbackLog.listen();
    var orka = LogFactory.getLog(FallbackLog.LOGGER);

    orka.warn(LINE.formatted(5, 3, "io.github.ap3008.orka.core.internal.FallbackException"));
    orka.warn(LINE.formatted(9, 3, "io.github.ap3008.orka.core.internal.FallbackException"));
    orka.warn(LINE.formatted(5, 11, "io.github.ap3008.orka.core.internal.FallbackException"));
    orka.warn(LINE.formatted(6, 0, "java.lang.IllegalStateException"));
    orka.warn("Another text");
    orka.info("ORKA fallback ended for payments-3");

    assertEquals(new FallbackLog.Summary(3, 2, 2), log.summary());
  }
}
