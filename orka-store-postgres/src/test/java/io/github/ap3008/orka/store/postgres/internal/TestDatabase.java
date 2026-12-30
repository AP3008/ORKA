package io.github.ap3008.orka.store.postgres.internal;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.core.testing.HeldEvent;
import io.github.ap3008.orka.core.testing.SkippedEvent;
import io.github.ap3008.orka.core.testing.TestVersions;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.Optional;
import javax.sql.DataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** One PostgreSQL for all tests of this module. Testcontainers removes it when the JVM ends. */
final class TestDatabase {

  private static final PostgreSQLContainer POSTGRES = TestVersions.postgres();

  static {
    POSTGRES.start();
  }

  private TestDatabase() {}

  /** Connects to a new, empty database. */
  static DataSource create(String name) throws SQLException {
    execute(connectTo(POSTGRES.getDatabaseName()), "create database " + name);
    return connectTo(name);
  }

  private static DataSource connectTo(String database) {
    var url =
        "jdbc:postgresql://"
            + POSTGRES.getHost()
            + ":"
            + POSTGRES.getMappedPort(5432)
            + "/"
            + database;
    return Interceptor.proxy(
        DataSource.class,
        (proxy, method, arguments) ->
            DriverManager.getConnection(url, POSTGRES.getUsername(), POSTGRES.getPassword()));
  }

  static void execute(DataSource database, String sql) throws SQLException {
    try (var connection = database.getConnection();
        var statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }

  static void empty(DataSource database) throws SQLException {
    execute(database, "truncate orka.partition_claim, orka.held_key, orka.held_event");
  }

  /** The SQL's parameters are the group, topic and partition, and one more. */
  static PreparedStatement prepare(
      Connection connection, String sql, GroupPartition partition, Object last)
      throws SQLException {
    var statement = connection.prepareStatement(sql);
    statement.setString(1, partition.group());
    statement.setString(2, partition.topic());
    statement.setInt(3, partition.partition());
    statement.setObject(4, last);
    return statement;
  }

  static Optional<HeldEvent> heldEvent(DataSource database, GroupPartition partition, long position)
      throws SQLException {
    try (var connection = database.getConnection();
        var statement =
            prepare(
                connection,
                "select * from orka.held_event where group_id = ? and topic = ? and partition = ?"
                    + " and record_offset = ? and state = 'HELD'",
                partition,
                position)) {
      try (var row = statement.executeQuery()) {
        return row.next() ? Optional.of(heldEvent(row)) : Optional.empty();
      }
    }
  }

  static Optional<SkippedEvent> skippedEvent(
      DataSource database, GroupPartition partition, long position) throws SQLException {
    try (var connection = database.getConnection();
        var statement =
            prepare(
                connection,
                "select *, num_nonnulls(key_hash, record_key, record_value, record_headers,"
                    + " record_timestamp, record_timestamp_type, record_leader_epoch, last_error) = 0 as wiped from orka.held_event"
                    + " where group_id = ? and topic = ? and partition = ? and record_offset = ?"
                    + " and state = 'SKIPPED'",
                partition,
                position)) {
      try (var row = statement.executeQuery()) {
        if (!row.next()) {
          return Optional.empty();
        }
        return Optional.of(
            new SkippedEvent(
                row.getBoolean("wiped") ? null : heldEvent(row),
                row.getString("skipped_by"),
                row.getString("skip_reason"),
                row.getObject("finished_at", OffsetDateTime.class).toInstant()));
      }
    }
  }

  static HeldEvent heldEvent(ResultSet row) throws SQLException {
    var event =
        new RawEvent(
            row.getLong("record_offset"),
            row.getLong("record_timestamp"),
            row.getString("record_timestamp_type"),
            row.getObject("record_leader_epoch", Integer.class),
            row.getBytes("record_key"),
            row.getBytes("record_value"),
            HeaderBytes.read(row.getBytes("record_headers")));
    return new HeldEvent(
        row.getBytes("key_hash"),
        event,
        row.getInt("attempts"),
        row.getString("last_error"),
        row.getObject("held_at", OffsetDateTime.class).toInstant());
  }
}
