package io.github.ap3008.orka.store.postgres.internal;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.OperatorStore;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.core.testing.HeldEvent;
import io.github.ap3008.orka.core.testing.HoldStoreOwnerContract;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class PostgresHoldStoreTest extends HoldStoreOwnerContract {

  private static final GroupPartition PARTITION = new GroupPartition("payments", "transfers", 0);

  private static DataSource database;

  @BeforeAll
  static void createTables() throws SQLException {
    database = TestDatabase.create("contract");
    PostgresSchema.migrate(database);
  }

  @BeforeEach
  void empty() throws SQLException {
    TestDatabase.empty(database);
  }

  /** G1. Neither a lost answer nor another event of the same key starts a second hold. */
  @Test
  void reportsOnlyOneStartForRepeatedAndFurtherEvents() {
    var starts = new ArrayList<Long>();
    var store =
        new PostgresHoldStore(
            database,
            new PostgresHoldStore.Observer() {
              @Override
              public void started(
                  GroupPartition partition, long offset, String type, boolean attention) {
                starts.add(offset);
              }
            });
    long epoch = store.raiseEpoch(PARTITION);
    byte[] key = {1};
    for (long offset : List.of(1L, 1L, 2L)) {
      var event = new RawEvent(offset, 0, "CreateTime", null, key, null, List.of());
      store.hold(PARTITION, epoch, key, event, "Failure", null);
    }
    assertEquals(List.of(1L), starts);
  }

  @Test
  void g1EventWithA10KilobyteKeyIsHeld() throws SQLException {
    byte[] key = new byte[10_240];
    new Random(1).nextBytes(key);
    long epoch = store().raiseEpoch(PARTITION);

    store()
        .hold(
            PARTITION,
            epoch,
            new byte[] {1},
            new RawEvent(1, -1, "CreateTime", null, key, new byte[0], List.of()),
            "",
            Duration.ofSeconds(1));

    var event = TestDatabase.heldEvent(database, PARTITION, 1).orElseThrow().event();
    assertArrayEquals(key, event.key());
    assertArrayEquals(new byte[0], event.value());
  }

  /** Producers set the timestamp, so it can be any number, for example nanoseconds. */
  @ParameterizedTest
  @ValueSource(longs = {-1, Long.MAX_VALUE})
  void g1EventWithAnyTimestampIsHeldUnchanged(long timestamp) {
    long epoch = store().raiseEpoch(PARTITION);
    var event = new RawEvent(1, timestamp, "CreateTime", null, null, null, List.of());

    store().hold(PARTITION, epoch, new byte[] {1}, event, "", Duration.ofSeconds(1));

    assertEquals(timestamp, heldEvent(PARTITION, 1).orElseThrow().event().timestamp());
  }

  @Test
  void counting10000HeldEventsReadsOnlyAnIndex() throws SQLException {
    long epoch = store().raiseEpoch(PARTITION);
    TestDatabase.execute(
        database,
        "insert into orka.held_event (group_id, topic, partition, record_offset, key_hash,"
            + " record_value, state, held_at) select 'payments', 'transfers', n % 4, n,"
            + " int4send(n % 100), int4send(n), 'HELD', now() from generate_series(1, 40000) n");
    TestDatabase.execute(database, "vacuum analyze orka.held_event");
    var statements = new ArrayList<String>();
    var recorder = new Interceptor();
    recorder.sql =
        sql -> {
          statements.add(sql);
          return sql;
        };
    var event = new RawEvent(1, 0, "CreateTime", null, null, null, List.of());

    var count =
        new PostgresHoldStore(recorder.over(database))
            .count(PARTITION, epoch, new byte[] {1}, event);

    assertEquals(10_000, count.heldEvents());
    var counting = statements.stream().filter(sql -> sql.contains("count(*)")).toList().get(0);
    var plan = new StringBuilder();
    try (var connection = database.getConnection();
        var explain = connection.prepareStatement("explain " + counting)) {
      explain.setString(1, "payments");
      explain.setString(2, "transfers");
      explain.setInt(3, 0);
      try (var rows = explain.executeQuery()) {
        while (rows.next()) {
          plan.append(rows.getString(1)).append('\n');
        }
      }
    }
    assertTrue(plan.toString().contains("Index Only Scan using held_event_held"), plan::toString);
  }

  @Override
  protected HoldStore store() {
    return new PostgresHoldStore(database);
  }

  @Override
  protected void finish(GroupPartition partition, long position) {
    var event = heldEvent(partition, position).orElseThrow();
    update(
        partition,
        "update orka.held_event set state = 'DONE', finished_at = now(), key_hash = null,"
            + " record_key = null, record_value = null, record_headers = null, last_error = null"
            + " where group_id = ? and topic = ? and partition = ? and record_offset = ?",
        position);
    update(
        partition,
        "delete from orka.held_key k where group_id = ? and topic = ? and partition = ?"
            + " and key_hash = ? and not exists (select from orka.held_event e"
            + " where (e.group_id, e.topic, e.partition, e.key_hash)"
            + " = (k.group_id, k.topic, k.partition, k.key_hash) and e.state = 'HELD')",
        event.keyHash());
  }

  @Override
  protected OperatorStore operators() {
    return new PostgresHoldStore(database);
  }

  @Override
  protected Optional<HeldEvent> heldEvent(GroupPartition partition, long position) {
    try {
      return TestDatabase.heldEvent(database, partition, position);
    } catch (SQLException e) {
      throw new AssertionError(e);
    }
  }

  @Override
  protected Duration firstRetry(GroupPartition partition, byte[] keyHash) {
    try (var connection = database.getConnection();
        var statement =
            TestDatabase.prepare(
                connection,
                "select extract(epoch from next_attempt_at - (select min(held_at)"
                    + " from orka.held_event e where (e.group_id, e.topic, e.partition, e.key_hash)"
                    + " = (k.group_id, k.topic, k.partition, k.key_hash))) * 1000000"
                    + " from orka.held_key k where group_id = ? and topic = ? and partition = ?"
                    + " and key_hash = ?",
                partition,
                keyHash)) {
      try (var row = statement.executeQuery()) {
        row.next();
        return Duration.ofNanos(row.getLong(1) * 1000);
      }
    } catch (SQLException e) {
      throw new AssertionError(e);
    }
  }

  private static void update(GroupPartition partition, String sql, Object last) {
    try (var connection = database.getConnection();
        var statement = TestDatabase.prepare(connection, sql, partition, last)) {
      statement.executeUpdate();
    } catch (SQLException e) {
      throw new AssertionError(e);
    }
  }
}
