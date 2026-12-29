package io.github.ap3008.orka.store.postgres.internal;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.PartitionLostException;
import io.github.ap3008.orka.core.internal.RawEvent;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;

/**
 * Keeps holds in PostgreSQL, in the tables of {@link PostgresSchema}.
 *
 * <p>Every transaction locks rows in the order {@code partition_claim}, {@code held_key}, {@code
 * held_event}, because any other order can deadlock. It runs on a connection of its own from the
 * {@link DataSource}, which must never hand out one that is bound to the caller's transaction.
 */
public final class PostgresHoldStore implements HoldStore {

  private static final String THIS_PARTITION =
      " where group_id = ? and topic = ? and partition = ?";

  private final DataSource dataSource;

  public PostgresHoldStore(DataSource dataSource) {
    this.dataSource = dataSource;
  }

  /**
   * {@inheritDoc}
   *
   * <p>These must stay separate statements. Each one sees what was committed before it started, so
   * the reads see everything the old owner stored only if they start after the epoch's row is
   * locked.
   */
  @Override
  public Takeover takeOver(GroupPartition partition, long savedProgress) {
    return inTransaction(
        partition,
        transaction -> {
          long epoch =
              transaction
                  .query(
                      "insert into orka.partition_claim as claim (group_id, topic, partition, epoch)"
                          + " values (?, ?, ?, 1) on conflict (group_id, topic, partition)"
                          + " do update set epoch = claim.epoch + 1 returning epoch",
                      row -> row.getLong(1))
                  .get(0);
          var heldKeys =
              transaction.query(
                  "select key_hash from orka.held_key" + THIS_PARTITION, row -> row.getBytes(1));
          var storedPositions =
              transaction.query(
                  "select record_offset from orka.held_event"
                      + THIS_PARTITION
                      + " and record_offset >= ?",
                  row -> row.getLong(1),
                  savedProgress);
          return new Takeover(epoch, heldKeys, Set.copyOf(storedPositions));
        });
  }

  @Override
  public boolean append(GroupPartition partition, long epoch, byte[] keyHash, RawEvent event) {
    return inTransaction(
        partition,
        transaction -> {
          lockClaim(transaction, epoch);
          boolean onHold = lockHold(transaction, keyHash);
          if (isStored(transaction, event)) {
            return true;
          }
          if (onHold) {
            store(transaction, keyHash, event, 0, null);
          }
          return onHold;
        });
  }

  @Override
  public void hold(
      GroupPartition partition,
      long epoch,
      byte[] keyHash,
      RawEvent event,
      String error,
      Duration firstRetry) {
    inTransaction(
        partition,
        transaction -> {
          lockClaim(transaction, epoch);
          boolean onHold = lockHold(transaction, keyHash);
          if (isStored(transaction, event)) {
            return false;
          }
          if (!onHold) {
            transaction.update(
                "insert into orka.held_key"
                    + " (group_id, topic, partition, key_hash, record_key, state, next_attempt_at)"
                    + " values (?, ?, ?, ?, ?, 'WAITING', now() + ? * interval '1 microsecond')",
                keyHash,
                event.key(),
                firstRetry.dividedBy(ChronoUnit.MICROS.getDuration()));
          }
          store(transaction, keyHash, event, 1, error);
          return true;
        });
  }

  /**
   * Checks that the caller still owns the partition, and keeps it that way until the transaction
   * ends. A weaker lock would let the owner's next call run beside one that hasn't ended yet.
   */
  private static void lockClaim(Transaction transaction, long epoch) throws SQLException {
    var current =
        transaction.query(
            "select epoch from orka.partition_claim" + THIS_PARTITION + " for update",
            row -> row.getLong(1));
    if (!current.equals(List.of(epoch))) {
      throw new PartitionLostException(transaction.partition());
    }
  }

  private static boolean lockHold(Transaction transaction, byte[] keyHash) throws SQLException {
    return transaction.exists(
        "select 1 from orka.held_key" + THIS_PARTITION + " and key_hash = ? for update", keyHash);
  }

  private static boolean isStored(Transaction transaction, RawEvent event) throws SQLException {
    return transaction.exists(
        "select 1 from orka.held_event" + THIS_PARTITION + " and record_offset = ?",
        event.position());
  }

  private static void store(
      Transaction transaction, byte[] keyHash, RawEvent event, int attempts, @Nullable String error)
      throws SQLException {
    transaction.update(
        "insert into orka.held_event"
            + " (group_id, topic, partition, record_offset, key_hash, record_key, record_value,"
            + " record_headers, record_timestamp, state, attempts, last_error, held_at)"
            + " values (?, ?, ?, ?, ?, ?, ?, ?, ?, 'HELD', ?, ?, now())",
        event.position(),
        keyHash,
        event.key(),
        event.value(),
        HeaderBytes.of(event.headers()),
        event.timestamp(),
        attempts,
        error);
    transaction.update(
        "delete from orka.held_event"
            + THIS_PARTITION
            + " and record_offset < ? and state = 'DONE'",
        event.position());
  }

  /**
   * Runs one transaction and hands the connection back as it was. The isolation level and the
   * timeouts are set for this transaction only, so the pool's next user never sees them. The
   * timeouts are the server's: one also ends a wait for a row lock, the other rolls back when this
   * instance stops halfway, which would otherwise keep the partition locked.
   */
  private <T> T inTransaction(GroupPartition partition, Work<T> work) {
    Connection connection;
    try {
      connection = dataSource.getConnection();
    } catch (SQLException e) {
      throw new IllegalStateException("Could not connect to PostgreSQL", e);
    }
    try (connection) {
      boolean autoCommit = connection.getAutoCommit();
      connection.setAutoCommit(false);
      T result;
      try {
        try (var settings = connection.createStatement()) {
          settings.execute("set transaction isolation level read committed");
          settings.execute("set local statement_timeout = '5s'");
          settings.execute("set local idle_in_transaction_session_timeout = '5s'");
        }
        result = work.run(new Transaction(connection, partition));
        connection.commit();
      } catch (Throwable failure) {
        rollBack(connection, autoCommit, failure);
        throw failure;
      }
      connection.setAutoCommit(autoCommit);
      return result;
    } catch (SQLException e) {
      throw withoutRowContents(e);
    }
  }

  /** Auto-commit is only restored after a rollback that worked, because restoring it commits. */
  private static void rollBack(Connection connection, boolean autoCommit, Throwable failure) {
    try {
      connection.rollback();
      connection.setAutoCommit(autoCommit);
    } catch (SQLException e) {
      failure.addSuppressed(e);
    }
  }

  /**
   * PostgreSQL's messages can quote the row that failed, and this exception will be logged. So it
   * only keeps the error code and the place.
   */
  private static IllegalStateException withoutRowContents(SQLException e) {
    var failure = new IllegalStateException("PostgreSQL failed with SQLSTATE " + e.getSQLState());
    failure.setStackTrace(e.getStackTrace());
    return failure;
  }

  @FunctionalInterface
  private interface Work<T> {
    T run(Transaction transaction) throws SQLException;
  }

  @FunctionalInterface
  private interface Row<T> {
    T read(ResultSet row) throws SQLException;
  }

  /** Runs statements whose first three parameters are the group, topic and partition. */
  private record Transaction(Connection connection, GroupPartition partition) {

    <T> List<T> query(String sql, Row<T> row, @Nullable Object... others) throws SQLException {
      try (var statement = connection.prepareStatement(sql)) {
        bind(statement, others);
        var result = new ArrayList<T>();
        try (var rows = statement.executeQuery()) {
          while (rows.next()) {
            result.add(row.read(rows));
          }
        }
        return result;
      }
    }

    boolean exists(String sql, Object other) throws SQLException {
      return !query(sql, row -> true, other).isEmpty();
    }

    void update(String sql, @Nullable Object... others) throws SQLException {
      try (var statement = connection.prepareStatement(sql)) {
        bind(statement, others);
        statement.executeUpdate();
      }
    }

    private void bind(PreparedStatement statement, @Nullable Object... others) throws SQLException {
      statement.setString(1, partition.group());
      statement.setString(2, partition.topic());
      statement.setInt(3, partition.partition());
      for (int i = 0; i < others.length; i++) {
        statement.setObject(i + 4, others[i]);
      }
    }
  }
}
