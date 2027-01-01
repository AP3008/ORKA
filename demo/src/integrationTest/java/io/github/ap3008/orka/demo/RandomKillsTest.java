package io.github.ap3008.orka.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.util.FileSystemUtils;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * {@link RandomKills} with ORKA. Runs only if the system property {@code orka.random.kills} says
 * how often to kill, because each kill takes about 10 seconds. {@code orka.random.seed} repeats a
 * {@link KillPlan}:
 *
 * <pre>{@code
 * ./gradlew :demo:integrationTest --rerun --tests '*.RandomKillsTest' \
 *     -Dorka.random.kills=3
 * }</pre>
 *
 * <p>The output of the apps and the tables of the history are kept in {@code
 * build/reports/random-kills}.
 */
@EnabledIfSystemProperty(named = "orka.random.kills", matches = ".+")
class RandomKillsTest {

  private static final Path REPORTS = Path.of("build", "reports", "random-kills");

  /** G1, G2, G4 and G5. Every event finishes, and in order, wherever the kills hit. */
  @Test
  void g1G2G4G5EveryEventFinishesInOrder() throws Exception {
    FileSystemUtils.deleteRecursively(REPORTS);
    Files.createDirectories(REPORTS);
    var seed = System.getProperty("orka.random.seed", "");
    var plan = new KillPlan(seed.isEmpty() ? new Random().nextInt(1 << 30) : Long.parseLong(seed));
    try (KafkaContainer kafka = new Containers().kafka();
        PostgreSQLContainer postgres = new Containers().postgres()) {
      kafka.start();
      postgres.start();
      try (var kills = new RandomKills("orka", plan, kafka, postgres, REPORTS)) {
        var outcome = kills.run(Integer.parseInt(System.getProperty("orka.random.kills")));

        assertTrue(outcome.finished());
        assertEquals(0, outcome.lost());
        assertEquals(0, outcome.outOfOrder());
        assertEquals(0, outcome.gaps());
        assertEquals(outcome.sent(), outcome.ledgerRows());
      }
    }
  }
}
