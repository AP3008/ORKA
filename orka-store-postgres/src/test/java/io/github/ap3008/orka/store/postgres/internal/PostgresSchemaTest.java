package io.github.ap3008.orka.store.postgres.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.SQLException;
import java.util.List;
import java.util.TreeSet;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class PostgresSchemaTest {

  @Test
  void instancesThatStartTogetherCreateTheTablesOnce() throws Exception {
    var database = TestDatabase.create("together");
    var start = new CyclicBarrier(2);
    var threads = Executors.newFixedThreadPool(2);
    try {
      var instances =
          List.of(
              threads.submit(() -> migrateAt(start, database)),
              threads.submit(() -> migrateAt(start, database)));
      for (var instance : instances) {
        instance.get();
      }
    } finally {
      threads.shutdownNow();
    }

    PostgresSchema.migrate(database);

    assertEquals(
        List.of(
            "orka.flyway_schema_history",
            "orka.held_event",
            "orka.held_key",
            "orka.partition_claim"),
        tables(database));
  }

  @Test
  void flywayOfTheApplicationDoesNotFindOrkasScripts() throws SQLException {
    var database = TestDatabase.create("application");

    assertEquals(0, Flyway.configure().dataSource(database).load().info().all().length);
  }

  private static Void migrateAt(CyclicBarrier start, DataSource database) throws Exception {
    start.await();
    PostgresSchema.migrate(database);
    return null;
  }

  private static List<String> tables(DataSource database) throws SQLException {
    var tables = new TreeSet<String>();
    try (var connection = database.getConnection();
        var statement = connection.createStatement();
        var rows =
            statement.executeQuery(
                "select schemaname || '.' || tablename from pg_tables"
                    + " where schemaname not in ('pg_catalog', 'information_schema')")) {
      while (rows.next()) {
        tables.add(rows.getString(1));
      }
    }
    return List.copyOf(tables);
  }
}
