package io.github.ap3008.orka.store.postgres.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.LeaseStore;
import io.github.ap3008.orka.core.internal.OperatorStore;
import io.github.ap3008.orka.core.testing.OperatorStoreContract;
import java.sql.SQLException;
import java.util.ArrayList;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class PostgresOperatorStoreTest extends OperatorStoreContract {

  private static DataSource database;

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
    return new PostgresHoldStore(database);
  }

  @Override
  protected LeaseStore leases() {
    return new PostgresHoldStore(database);
  }

  @Override
  protected OperatorStore operators() {
    return new PostgresHoldStore(database);
  }
}
