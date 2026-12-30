package io.github.ap3008.orka.benchmarks;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.Test;

class SettingsTest {

  /** The sizes from the ticket. Only a smoke run may be this small. */
  @Test
  void sizesHaveTheirPromisedTraffic() {
    var smoke = Settings.of("smoke");
    var full = Settings.of("full");

    assertEquals(100, smoke.customers());
    assertEquals(3, smoke.partitions());
    assertEquals(10, smoke.warmUpSeconds() + smoke.measuredSeconds());
    assertEquals(10_000, full.customers());
    assertEquals(12, full.partitions());
    assertEquals(120, full.warmUpSeconds());
    assertEquals(300, full.measuredSeconds());
    assertThrows(IllegalArgumentException.class, () -> Settings.of("huge"));
  }

  @Test
  void anySettingCanBeChanged() {
    var changed = Settings.of("smoke").with(Map.of("failingCustomers", "10", "seed", "7"));

    assertEquals(10, changed.failingCustomers());
    assertEquals(7, changed.seed());
    assertEquals(100, changed.customers());
  }

  @Test
  void refusesSettingsThatCouldNotBeMeasured() {
    assertAll(
        () -> assertRefused("failingCustomer", "1", "Unknown setting: failingCustomer."),
        () -> assertRefused("failingCustomers", "101", "There are only 100 customers."),
        () -> assertRefused("failureSeconds", "9", "must end within the measured time"),
        () -> assertRefused("eventsPerSecond", "-1", "can't be negative"));
  }

  private static void assertRefused(String name, String value, String reason) {
    var refusal =
        assertThrows(RuntimeException.class, () -> Settings.of("smoke").with(Map.of(name, value)));
    assertTrue(refusal.getMessage().contains(reason));
  }
}
