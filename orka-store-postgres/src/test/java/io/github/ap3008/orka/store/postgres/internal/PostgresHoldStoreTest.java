package io.github.ap3008.orka.store.postgres.internal;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.core.testing.HeldEvent;
import io.github.ap3008.orka.core.testing.HoldStoreOwnerContract;
import java.sql.SQLException;
import java.time.Duration;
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

  @Test
  void g1EventWithA10KilobyteKeyIsHeld() throws SQLException {
    byte[] key = new byte[10_240];
    new Random(1).nextBytes(key);
    long epoch = store().takeOver(PARTITION, 0).epoch();

    store()
        .hold(
            PARTITION,
            epoch,
            new byte[] {1},
            new RawEvent(1, -1, key, new byte[0], List.of()),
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
    long epoch = store().takeOver(PARTITION, 0).epoch();
    var event = new RawEvent(1, timestamp, null, null, List.of());

    store().hold(PARTITION, epoch, new byte[] {1}, event, "", Duration.ofSeconds(1));

    assertEquals(timestamp, heldEvent(PARTITION, 1).orElseThrow().event().timestamp());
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
            connection.prepareStatement(
                "select extract(epoch from next_attempt_at - (select min(held_at)"
                    + " from orka.held_event e where (e.group_id, e.topic, e.partition, e.key_hash)"
                    + " = (k.group_id, k.topic, k.partition, k.key_hash))) * 1000000"
                    + " from orka.held_key k where group_id = ? and topic = ? and partition = ?"
                    + " and key_hash = ?")) {
      statement.setString(1, partition.group());
      statement.setString(2, partition.topic());
      statement.setInt(3, partition.partition());
      statement.setBytes(4, keyHash);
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
        var statement = connection.prepareStatement(sql)) {
      statement.setString(1, partition.group());
      statement.setString(2, partition.topic());
      statement.setInt(3, partition.partition());
      statement.setObject(4, last);
      statement.executeUpdate();
    } catch (SQLException e) {
      throw new AssertionError(e);
    }
  }
}
