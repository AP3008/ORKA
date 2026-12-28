package io.github.ap3008.orka.store.postgres;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.DriverManager;
import java.sql.SQLException;
import org.junit.jupiter.api.Test;
import org.testcontainers.postgresql.PostgreSQLContainer;

class PostgresContainerTest {

  @Test
  void writesAndReadsOneRow() throws SQLException {
    try (var postgres = new PostgreSQLContainer("postgres:18")) {
      postgres.start();
      try (var connection =
              DriverManager.getConnection(
                  postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
          var statement = connection.createStatement()) {
        statement.execute("create table greeting (message text not null)");
        statement.executeUpdate("insert into greeting values ('hello')");

        try (var rows = statement.executeQuery("select message from greeting")) {
          assertTrue(rows.next());
          assertEquals("hello", rows.getString("message"));
        }
      }
    }
  }
}
