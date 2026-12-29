package io.github.ap3008.orka.store.postgres.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.github.ap3008.orka.core.testing.RandomRun;
import io.github.ap3008.orka.core.testing.RandomRuns;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The real owner and worker on the real store, in random schedules. {@link RandomRuns} says how to
 * replay a seed.
 */
class PostgresRandomRunsTest {

  private static final Queue<Connection> IDLE = new ConcurrentLinkedQueue<>();
  private static DataSource database;

  @BeforeAll
  static void createTables() throws SQLException {
    database = TestDatabase.create("random_runs");
    PostgresSchema.migrate(database);
  }

  @AfterAll
  static void close() throws SQLException {
    for (var connection : IDLE) {
      connection.close();
    }
  }

  @Test
  void g1g2g4g5HoldInRandomRuns() {
    RandomRuns.check(
        ":orka-store-postgres:test --tests '*.PostgresRandomRunsTest'",
        200,
        Set.of(),
        PostgresRandomRunsTest::store);
  }

  @Test
  void seedGivesTheSameHistoryAgain() {
    assertEquals(
        RandomRun.of(42, PostgresRandomRunsTest::store),
        RandomRun.of(42, PostgresRandomRunsTest::store));
  }

  private static PostgresRandomRunStore store(RandomRun run) {
    return new PostgresRandomRunStore(run, database, IDLE);
  }
}
