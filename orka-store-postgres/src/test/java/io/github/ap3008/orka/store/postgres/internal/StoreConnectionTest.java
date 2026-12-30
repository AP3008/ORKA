package io.github.ap3008.orka.store.postgres.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.PartitionLostException;
import io.github.ap3008.orka.core.internal.RawEvent;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** What the store does to a pooled connection, and what it reports when PostgreSQL fails. */
@Timeout(60)
class StoreConnectionTest {

  private static final GroupPartition PARTITION = new GroupPartition("payments", "transfers", 0);
  private static final byte[] SAM = {1};

  private static DataSource database;

  private final Interceptor pool = new Interceptor();
  private final PostgresHoldStore store = new PostgresHoldStore(pool.over(database));
  private Connection connection;
  private long epoch;

  @BeforeAll
  static void createTables() throws SQLException {
    database = TestDatabase.create("connections");
    PostgresSchema.migrate(database);
  }

  @BeforeEach
  void takeOver() throws SQLException {
    TestDatabase.empty(database);
    connection = database.getConnection();
    try (var statement = connection.createStatement()) {
      statement.execute("set statement_timeout = '77s'");
      statement.execute("set idle_in_transaction_session_timeout = '88s'");
      statement.execute("set default_transaction_isolation = 'repeatable read'");
    }
    pool.pooled = connection;
    epoch = store.raiseEpoch(PARTITION);
  }

  @AfterEach
  void close() throws SQLException {
    connection.close();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void connectionIsReturnedAsItWas(boolean autoCommit) throws SQLException {
    connection.setAutoCommit(autoCommit);

    hold("");
    assertReturnedAsItWas(autoCommit);

    epoch--;
    assertThrows(PartitionLostException.class, () -> hold(""));
    assertReturnedAsItWas(autoCommit);
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 3000, 9000})
  void boundsSilentReadsOnlyWhileBorrowingTheConnection(int original) throws SQLException {
    connection.setNetworkTimeout(Runnable::run, original);
    pool.beforeCommit =
        () -> {
          try {
            assertEquals(original == 3000 ? 3000 : 6000, connection.getNetworkTimeout());
          } catch (SQLException e) {
            throw new AssertionError(e);
          }
        };
    hold("");
    assertEquals(original, connection.getNetworkTimeout());
    epoch--;
    assertThrows(PartitionLostException.class, () -> hold(""));
    assertEquals(original, connection.getNetworkTimeout());
  }

  @Test
  void rowLockHeldByAnotherSessionFailsTheStoreAfter5Seconds() throws SQLException {
    try (var other = database.getConnection();
        var statement = other.createStatement()) {
      other.setAutoCommit(false);
      statement.execute("select from orka.partition_claim for update");

      long start = System.nanoTime();
      var failure = assertThrows(IllegalStateException.class, () -> hold(""));
      var waited = Duration.ofNanos(System.nanoTime() - start);

      assertEquals("PostgreSQL failed with SQLSTATE 57014", failure.getMessage());
      assertTrue(waited.toMillis() >= 4900 && waited.toSeconds() < 10, waited::toString);
      assertReturnedAsItWas(true);
    }
    hold("");
  }

  @Test
  void g4FailureLeavesNoHoldBehind() throws SQLException {
    holdRefusedByPostgres();

    assertReturnedAsItWas(true);
    assertEquals(List.of(), store.takeOver(PARTITION, epoch, 0).heldKeys());
  }

  @Test
  void failureDoesNotQuoteTheEvent() throws SQLException {
    var log = new StringWriter();
    holdRefusedByPostgres().printStackTrace(new PrintWriter(log));

    assertFalse(log.toString().contains("sam's address"), log::toString);
    assertTrue(log.toString().contains("SQLSTATE 23514"), log::toString);
  }

  @Test
  void failingRollbackDoesNotHideTheFirstError() {
    pool.beforeCommit =
        () -> {
          try {
            TestDatabase.execute(
                database,
                "select pg_terminate_backend(pid, 5000) from pg_stat_activity"
                    + " where datname = 'connections' and state = 'idle in transaction'");
          } catch (SQLException e) {
            throw new AssertionError(e);
          }
        };

    var failure = assertThrows(IllegalStateException.class, () -> hold(""));

    assertTrue(failure.getMessage().matches(".* SQLSTATE (57P01|08006)"), failure::getMessage);
  }

  private IllegalStateException holdRefusedByPostgres() throws SQLException {
    TestDatabase.execute(
        database, "alter table orka.held_event add constraint refused check (attempts < 0)");
    try {
      return assertThrows(IllegalStateException.class, () -> hold("sam's address"));
    } finally {
      TestDatabase.execute(database, "alter table orka.held_event drop constraint refused");
    }
  }

  private void hold(String error) {
    store.hold(
        PARTITION,
        epoch,
        SAM,
        new RawEvent(1, 0, "CreateTime", null, SAM, SAM, List.of()),
        error,
        Duration.ofSeconds(1));
  }

  private void assertReturnedAsItWas(boolean autoCommit) throws SQLException {
    assertEquals(autoCommit, connection.getAutoCommit());
    try (var other = database.getConnection();
        var statement = other.createStatement();
        var open =
            statement.executeQuery(
                "select from pg_stat_activity where datname = 'connections'"
                    + " and state like 'idle in transaction%' and query not like '%for update'")) {
      assertFalse(open.next(), "a transaction is still open");
    }
    try (var statement = connection.createStatement();
        var settings =
            statement.executeQuery(
                "select current_setting('statement_timeout'),"
                    + " current_setting('idle_in_transaction_session_timeout'),"
                    + " current_setting('transaction_isolation')")) {
      settings.next();
      assertEquals("77s", settings.getString(1));
      assertEquals("88s", settings.getString(2));
      assertEquals("repeatable read", settings.getString(3));
    }
    if (!autoCommit) {
      connection.rollback();
    }
  }
}
