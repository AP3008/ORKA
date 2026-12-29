package io.github.ap3008.orka.store.postgres.internal;

import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.core.internal.RawEvent.Header;
import io.github.ap3008.orka.core.testing.HeldEvent;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import javax.sql.DataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** One PostgreSQL 18 for all tests of this module. Testcontainers removes it when the JVM ends. */
final class TestDatabase {

  private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18");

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
        if (!row.next()) {
          return Optional.empty();
        }
        var event =
            new RawEvent(
                position,
                row.getLong("record_timestamp"),
                row.getBytes("record_key"),
                row.getBytes("record_value"),
                headers(row.getBytes("record_headers")));
        return Optional.of(
            new HeldEvent(
                row.getBytes("key_hash"),
                event,
                row.getInt("attempts"),
                row.getString("last_error")));
      }
    }
  }

  private static List<Header> headers(byte[] bytes) {
    var in = ByteBuffer.wrap(bytes);
    var headers = new ArrayList<Header>();
    while (in.hasRemaining()) {
      headers.add(new Header(new String(next(in), StandardCharsets.UTF_8), next(in)));
    }
    return headers;
  }

  private static byte[] next(ByteBuffer in) {
    int length = in.getInt();
    if (length == -1) {
      return null;
    }
    assertTrue(length <= in.remaining());
    byte[] bytes = new byte[length];
    in.get(bytes);
    return bytes;
  }
}
