package io.github.ap3008.orka.store.postgres.internal;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.LeaseStore;
import io.github.ap3008.orka.core.internal.OperatorStore;
import io.github.ap3008.orka.core.testing.HeldEvent;
import io.github.ap3008.orka.core.testing.RandomRun;
import io.github.ap3008.orka.core.testing.RandomRunStore;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;

/**
 * The PostgreSQL store for one random run. Runs share the database, but each has its own consumer
 * group.
 *
 * <p>The store's SQL gets the simulated time instead of PostgreSQL's, so no run has to wait. A
 * transaction that must commit late stays open on its connection. A call that needs its locks fails
 * after 20 ms, because the one thread that may run can't wait for it.
 */
final class PostgresRandomRunStore implements RandomRunStore {

  private static final String SESSION =
      "set lock_timeout = '20ms'; set synchronous_commit = off; set jit = off";
  private static final AtomicInteger RUNS = new AtomicInteger();

  private final GroupPartition partition =
      new GroupPartition("run " + RUNS.incrementAndGet(), "transfers", 0);
  private final DataSource database;
  private final Queue<Connection> idle;
  private final PostgresHoldStore store;
  private boolean keepNextOpen;
  private Connection open;

  /**
   * @param idle connections that no run uses, shared by all runs
   */
  PostgresRandomRunStore(RandomRun run, DataSource database, Queue<Connection> idle) {
    this.database = database;
    this.idle = idle;
    var time = new Interceptor();
    time.sql =
        sql ->
            sql.replaceAll(
                "(now|clock_timestamp)\\(\\)", "timestamptz '" + run.clock().instant() + "'");
    this.store = new PostgresHoldStore(time.over(connections()));
  }

  @Override
  public GroupPartition partition() {
    return partition;
  }

  @Override
  public HoldStore holdStore() {
    return store;
  }

  @Override
  public LeaseStore leaseStore() {
    return store;
  }

  @Override
  public OperatorStore operatorStore() {
    return store;
  }

  @Override
  public Set<ByteBuffer> holds() {
    return keys("select key_hash from orka.held_key where group_id = ?");
  }

  @Override
  public Set<ByteBuffer> holdsThatNeedAttention() {
    return keys(
        "select key_hash from orka.held_key where group_id = ? and state = 'NEEDS_ATTENTION'");
  }

  private Set<ByteBuffer> keys(String sql) {
    return Set.copyOf(query(sql, row -> ByteBuffer.wrap(row.getBytes(1))));
  }

  @Override
  public List<HeldEvent> heldEvents() {
    return query(
        "select * from orka.held_event where group_id = ? and state = 'HELD'",
        TestDatabase::heldEvent);
  }

  @Override
  public boolean canCommitLate() {
    return true;
  }

  @Override
  public void keepNextTransactionOpen() {
    keepNextOpen = true;
  }

  @Override
  public boolean isLockTimeout(RuntimeException failure) {
    return failure.getMessage().endsWith("SQLSTATE 55P03");
  }

  @Override
  public void commitLate() {
    if (open == null) {
      return;
    }
    try {
      open.commit();
      open.setAutoCommit(true);
    } catch (SQLException e) {
      throw new AssertionError(e);
    }
    idle.add(open);
    open = null;
  }

  private interface Row<T> {
    T read(ResultSet row) throws SQLException;
  }

  private <T> List<T> query(String sql, Row<T> row) {
    try {
      var connection = connect();
      try (var statement = connection.prepareStatement(sql)) {
        statement.setString(1, partition.group());
        var result = new ArrayList<T>();
        try (var rows = statement.executeQuery()) {
          while (rows.next()) {
            result.add(row.read(rows));
          }
        }
        return result;
      } finally {
        idle.add(connection);
      }
    } catch (SQLException e) {
      throw new AssertionError(e);
    }
  }

  private DataSource connections() {
    return Interceptor.proxy(DataSource.class, (proxy, method, arguments) -> lend(connect()));
  }

  private Connection connect() throws SQLException {
    var connection = idle.poll();
    if (connection == null) {
      connection = database.getConnection();
      try (var statement = connection.createStatement()) {
        statement.execute(SESSION);
      }
    }
    return connection;
  }

  /** Once the transaction is kept open, nothing its caller does reaches the connection. */
  private Connection lend(Connection connection) {
    return Interceptor.proxy(
        Connection.class,
        (proxy, method, arguments) -> {
          if (connection.equals(open)) {
            return null;
          }
          switch (method.getName()) {
            case "commit" -> {
              if (keepNextOpen) {
                keepNextOpen = false;
                open = connection;
                return null;
              }
            }
            case "rollback" -> keepNextOpen = false;
            case "close" -> {
              idle.add(connection);
              return null;
            }
            default -> {}
          }
          return Interceptor.invoke(connection, method, arguments);
        });
  }
}
