package io.github.ap3008.orka.benchmarks;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.github.ap3008.orka.benchmarks.EventCost.Kind;
import io.github.ap3008.orka.core.testing.TestVersions;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;

/** What an event costs its consumer thread, counted with a real Kafka and PostgreSQL. */
class EventCostTest {

  /**
   * ADR 0008: healthy events never touch the database, and progress is saved before every stored
   * event. One save per event is Spring's own.
   */
  @Test
  void healthyEventsNeedNoDatabaseAndHeldOnesOneMoreSaveAndOneTransaction() throws Exception {
    try (var kafka = new KafkaContainer("apache/kafka:4.4.0");
        var postgres = TestVersions.postgres()) {
      Startables.deepStart(kafka, postgres).join();
      var connections =
          Map.of(
              "spring.kafka.bootstrap-servers", kafka.getBootstrapServers(),
              "spring.datasource.url", postgres.getJdbcUrl(),
              "spring.datasource.username", postgres.getUsername(),
              "spring.datasource.password", postgres.getPassword());

      var events = EventCost.run(connections, EventCost.settings("smoke"), 8).events();

      var counts = new ArrayList<String>();
      for (var event : events) {
        if (event.kind() == Kind.HEALTHY) {
          assertEquals(0, event.statements());
        }
        counts.add(
            "%s: %d saves, %d transactions"
                .formatted(event.kind(), event.progressSaves(), event.transactions()));
      }
      var round =
          List.of(
              "HEALTHY: 1 saves, 0 transactions",
              "FAILED: 2 saves, 1 transactions",
              "BEHIND: 2 saves, 1 transactions");
      var nearLimit =
          List.of(
              "FAILED_NEAR_LIMIT: 2 saves, 2 transactions",
              "BEHIND_NEAR_LIMIT: 2 saves, 2 transactions");
      var expected = new ArrayList<String>();
      for (int i = 0; i < 8; i++) {
        expected.addAll(round);
      }
      for (int i = 0; i < 2; i++) {
        expected.addAll(nearLimit);
      }
      assertEquals(expected, counts);
    }
  }
}
