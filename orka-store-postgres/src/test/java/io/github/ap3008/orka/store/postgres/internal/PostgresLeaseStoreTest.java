package io.github.ap3008.orka.store.postgres.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.LeaseStore;
import io.github.ap3008.orka.core.testing.HeldEvent;
import io.github.ap3008.orka.core.testing.LeaseStoreContract;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.LongStream;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class PostgresLeaseStoreTest extends LeaseStoreContract {

  private static DataSource database;

  @BeforeAll
  static void createTables() throws SQLException {
    database = TestDatabase.create("leases");
    PostgresSchema.migrate(database);
  }

  @AfterEach
  void empty() throws SQLException {
    TestDatabase.empty(database);
  }

  /** G1. Losing a lease or repeating a success must never count a retry or lift twice. */
  @Test
  void reportsOnlyRecordedRetriesAndLiftsEvenIfAnObserverThrows() throws SQLException {
    insertHolds(1, 1);
    TestDatabase.execute(
        database, "update orka.held_key set started_at = now() - interval '1 hour'");
    var changes = new ArrayList<String>();
    var store =
        new PostgresHoldStore(
            database,
            new PostgresHoldStore.Observer() {
              @Override
              public void failed(
                  GroupPartition partition, long offset, String type, boolean attention) {
                changes.add(type);
              }

              @Override
              public void succeeded(GroupPartition partition) {
                changes.add("success");
                throw new IllegalStateException();
              }

              @Override
              public void lifted(GroupPartition partition, Duration duration) {
                changes.add("lifted after " + duration.toHours());
              }
            });
    var first = store.claim("payments", "transfers", Duration.ofMinutes(1));
    store.failed(first, "Failure: secret", Duration.ZERO);
    var second = store.claim("payments", "transfers", Duration.ofMinutes(1));
    store.failed(first, "lost", null);
    store.succeeded(first, null);
    store.succeeded(second, null);
    store.succeeded(second, null);
    assertEquals(List.of("Failure", "success", "lifted after 1"), changes);
  }

  @Test
  void g2EightThreadsClaimEachOf1000KeysOnce() throws Exception {
    insertHolds(1_000, 1_000);
    var start = new CyclicBarrier(8);
    var threads = Executors.newFixedThreadPool(8);
    var claimed = new ArrayList<Long>();
    try {
      var claims = new ArrayList<Future<List<Long>>>();
      for (int i = 0; i < 8; i++) {
        claims.add(threads.submit(() -> claimAll(start)));
      }
      for (var claim : claims) {
        claimed.addAll(claim.get());
      }
    } finally {
      threads.shutdownNow();
    }

    assertEquals(
        LongStream.rangeClosed(1, 1_000).boxed().toList(), claimed.stream().sorted().toList());
  }

  @Test
  void g3ClaimFindsTheDueKeysByIndexAmongManyThatAreNotDue() throws SQLException {
    insertHolds(10_000, 10);
    TestDatabase.execute(database, "analyze orka.held_key");
    var statements = new ArrayList<String>();
    var recorder = new Interceptor();
    recorder.sql =
        sql -> {
          statements.add(sql);
          return sql;
        };
    new PostgresHoldStore(recorder.over(database)).claim("payments", "transfers", Duration.ZERO);

    var plan = new StringBuilder();
    try (var connection = database.getConnection();
        var explain = connection.prepareStatement("explain " + statements.get(0))) {
      explain.setString(1, "payments");
      explain.setString(2, "transfers");
      explain.setString(3, "payments");
      explain.setString(4, "transfers");
      try (var rows = explain.executeQuery()) {
        while (rows.next()) {
          plan.append(rows.getString(1)).append('\n');
        }
      }
    }

    assertTrue(plan.toString().contains("Index Scan using held_key_due"), plan::toString);
    assertFalse(plan.toString().contains("Sort"), plan::toString);
  }

  /** Each key has one held event, at the position that is the key's number. */
  private static void insertHolds(int keys, int due) throws SQLException {
    TestDatabase.execute(
        database,
        "insert into orka.held_key"
            + " (group_id, topic, partition, key_hash, state, next_attempt_at)"
            + " select 'payments', 'transfers', n % 4, int4send(n), 'WAITING',"
            + " now() + case when n <= "
            + due
            + " then interval '0' else interval '1 hour' end from generate_series(1, "
            + keys
            + ") n");
    TestDatabase.execute(
        database,
        "insert into orka.held_event (group_id, topic, partition, record_offset, key_hash,"
            + " record_headers, record_timestamp, state, held_at)"
            + " select 'payments', 'transfers', n % 4, n, int4send(n), '', 0, 'HELD', now()"
            + " from generate_series(1, "
            + keys
            + ") n");
  }

  private static List<Long> claimAll(CyclicBarrier start) throws Exception {
    var positions = new ArrayList<Long>();
    try (var connection = database.getConnection()) {
      var pool = new Interceptor();
      pool.pooled = connection;
      var store = new PostgresHoldStore(pool.over(database));
      start.await();
      while (true) {
        var lease = store.claim("payments", "transfers", Duration.ofHours(1));
        if (lease == null) {
          return positions;
        }
        positions.add(lease.event().position());
      }
    }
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
  protected Optional<HeldEvent> heldEvent(GroupPartition partition, long position) {
    try {
      return TestDatabase.heldEvent(database, partition, position);
    } catch (SQLException e) {
      throw new AssertionError(e);
    }
  }

  @Override
  protected boolean needsAttention(GroupPartition partition, byte[] keyHash) {
    try (var connection = database.getConnection();
        var statement =
            TestDatabase.prepare(
                connection,
                "select from orka.held_key where group_id = ? and topic = ? and partition = ?"
                    + " and key_hash = ? and state = 'NEEDS_ATTENTION' and lease_token is null"
                    + " and lease_until is null",
                partition,
                keyHash)) {
      try (var row = statement.executeQuery()) {
        return row.next();
      }
    } catch (SQLException e) {
      throw new AssertionError(e);
    }
  }

  @Override
  protected boolean isWiped(GroupPartition partition, long position) {
    try (var connection = database.getConnection();
        var statement =
            TestDatabase.prepare(
                connection,
                "select from orka.held_event where group_id = ? and topic = ? and partition = ?"
                    + " and record_offset = ? and state = 'DONE' and finished_at is not null"
                    + " and num_nonnulls(key_hash, record_key, record_value, record_headers,"
                    + " record_timestamp, record_timestamp_type, record_leader_epoch,"
                    + " last_error) = 0",
                partition,
                position)) {
      try (var row = statement.executeQuery()) {
        return row.next();
      }
    } catch (SQLException e) {
      throw new AssertionError(e);
    }
  }
}
