package io.github.ap3008.orka.store.postgres.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.LeaseStore;
import io.github.ap3008.orka.core.internal.OperatorStore;
import io.github.ap3008.orka.core.testing.OperatorStoreContract;
import io.github.ap3008.orka.core.testing.SkippedEvent;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Optional;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class PostgresOperatorStoreTest extends OperatorStoreContract {

  private static DataSource database;

  private final Interceptor clock = new Interceptor();
  private Duration passed = Duration.ZERO;

  @BeforeAll
  static void createTables() throws SQLException {
    database = TestDatabase.create("operators");
    PostgresSchema.migrate(database);
  }

  @AfterEach
  void empty() throws SQLException {
    TestDatabase.empty(database);
  }

  @Test
  void g3ListReadsOnlyTheHeldEventsOfItsPageByIndex() throws SQLException {
    insert10000HoldsAndOneWith10000MoreEvents();
    TestDatabase.execute(database, "analyze orka.held_key, orka.held_event");
    var statements = new ArrayList<String>();
    var recorder = new Interceptor();
    recorder.sql =
        sql -> {
          statements.add(sql);
          return sql;
        };
    var first =
        new PostgresHoldStore(recorder.over(database))
            .list("payments", "transfers", false, null, 1);
    assertEquals(10_001, first.get(0).heldEvents());

    var plan = new StringBuilder();
    try (var connection = database.getConnection();
        var explain = connection.prepareStatement("explain " + statements.get(0))) {
      explain.setString(1, "payments");
      explain.setString(2, "transfers");
      explain.setInt(3, -1);
      explain.setBytes(4, new byte[0]);
      explain.setBoolean(5, false);
      explain.setInt(6, 10);
      try (var rows = explain.executeQuery()) {
        while (rows.next()) {
          plan.append(rows.getString(1)).append('\n');
        }
      }
    }

    assertEquals(3, plan.toString().split("using held_event_held", -1).length, plan::toString);
    assertTrue(plan.toString().contains("using held_key_pkey"), plan::toString);
    assertFalse(plan.toString().contains("Seq Scan"), plan::toString);
  }

  /** The store ends a statement after 5 s, and PostgreSQL has no statistics about new tables. */
  @Test
  void g1RetryAllIsInTimeForManyKeysInTablesWithoutStatistics() throws SQLException {
    insert10000HoldsAndOneWith10000MoreEvents();
    TestDatabase.execute(
        database,
        "delete from pg_statistic where starelid"
            + " in ('orka.held_key'::regclass, 'orka.held_event'::regclass)");

    assertEquals(10_000, operators().retryAll("payments", "transfers"));
  }

  /** 10,000 events are due for the clean-up, 5,000 were skipped later, and 5,000 are held. */
  @Test
  void cleanUpAfterAMassSkipFindsItsEventsByIndexWithoutStatistics() throws SQLException {
    TestDatabase.execute(
        database,
        "insert into orka.held_event (group_id, topic, partition, record_offset, key_hash,"
            + " record_value, state, held_at, finished_at)"
            + " select 'payments', 'transfers', n % 4, n, int4send(n), int4send(n),"
            + " case when n > 15000 then 'HELD' else 'SKIPPED' end, now(),"
            + " case when n <= 10000 then now() - interval '8 days'"
            + " when n <= 15000 then now() end from generate_series(1, 20000) n");
    TestDatabase.execute(
        database, "delete from pg_statistic where starelid = 'orka.held_event'::regclass");
    var statements = new ArrayList<String>();
    var recorder = new Interceptor();
    recorder.sql =
        sql -> {
          statements.add(sql);
          return sql;
        };

    new PostgresHoldStore(recorder.over(database)).wipeSkipped(Duration.ofDays(7));

    try (var connection = database.getConnection();
        var statement = connection.createStatement();
        var rows =
            statement.executeQuery(
                "select count(*) filter (where record_offset <= 10000 and key_hash is null),"
                    + " count(key_hash) from orka.held_event")) {
      rows.next();
      assertEquals(10_000, rows.getInt(1));
      assertEquals(10_000, rows.getInt(2));
    }
    var plan = new StringBuilder();
    try (var connection = database.getConnection();
        var explain = connection.prepareStatement("explain " + statements.get(0))) {
      explain.setLong(1, 0);
      explain.setInt(2, 500);
      try (var rows = explain.executeQuery()) {
        while (rows.next()) {
          plan.append(rows.getString(1)).append('\n');
        }
      }
    }
    assertTrue(plan.toString().contains("Scan on held_event_skipped"), plan::toString);
    assertFalse(plan.toString().contains("Seq Scan"), plan::toString);
  }

  private static void insert10000HoldsAndOneWith10000MoreEvents() throws SQLException {
    TestDatabase.execute(
        database,
        "insert into orka.held_key"
            + " (group_id, topic, partition, key_hash, state, next_attempt_at)"
            + " select 'payments', 'transfers', n % 4, int4send(n), 'WAITING', now()"
            + " from generate_series(1, 10000) n");
    TestDatabase.execute(
        database,
        "insert into orka.held_event (group_id, topic, partition, record_offset, key_hash,"
            + " record_headers, record_timestamp, state, held_at)"
            + " select 'payments', 'transfers', case when n > 10000 then 0 else n % 4 end, n,"
            + " int4send(case when n > 10000 then 4 else n end), '', 0, 'HELD', now()"
            + " from generate_series(1, 20000) n");
  }

  @Override
  protected HoldStore holds() {
    return new PostgresHoldStore(clock.over(database));
  }

  @Override
  protected LeaseStore leases() {
    return new PostgresHoldStore(clock.over(database));
  }

  @Override
  protected OperatorStore operators() {
    return new PostgresHoldStore(clock.over(database));
  }

  @Override
  protected Optional<SkippedEvent> skippedEvent(GroupPartition partition, long position) {
    try {
      return TestDatabase.skippedEvent(database, partition, position);
    } catch (SQLException e) {
      throw new AssertionError(e);
    }
  }

  @Override
  protected void pass(Duration time) {
    passed = passed.plus(time);
    clock.sql =
        sql ->
            sql.replaceAll(
                "(now|clock_timestamp)\\(\\)",
                "($1() + interval '" + passed.toSeconds() + " seconds')");
  }
}
