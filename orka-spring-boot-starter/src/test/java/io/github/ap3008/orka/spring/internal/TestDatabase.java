package io.github.ap3008.orka.spring.internal;

import io.github.ap3008.orka.core.testing.TestVersions;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * An empty database in the one PostgreSQL that all tests of this module share. Testcontainers
 * removes it when the JVM ends.
 */
record TestDatabase(String url) {

  private static final PostgreSQLContainer POSTGRES = TestVersions.postgres();
  private static final AtomicInteger CREATED = new AtomicInteger();

  static {
    POSTGRES.start();
  }

  static TestDatabase create() {
    var name = "test" + CREATED.incrementAndGet();
    named(POSTGRES.getDatabaseName()).execute("create database " + name);
    return named(name);
  }

  private static TestDatabase named(String name) {
    return new TestDatabase(
        "jdbc:postgresql://%s:%d/%s"
            .formatted(POSTGRES.getHost(), POSTGRES.getMappedPort(5432), name));
  }

  /** A pool of 2 is the smallest that ORKA can create its tables with. */
  String[] settings() {
    return new String[] {
      "spring.datasource.url=" + url,
      "spring.datasource.username=" + POSTGRES.getUsername(),
      "spring.datasource.password=" + POSTGRES.getPassword(),
      "spring.datasource.hikari.maximum-pool-size=2"
    };
  }

  DriverManagerDataSource connect() {
    return new DriverManagerDataSource(url, POSTGRES.getUsername(), POSTGRES.getPassword());
  }

  void execute(String sql) {
    new JdbcTemplate(connect()).execute(sql);
  }

  List<String> query(String sql) {
    return new JdbcTemplate(connect()).queryForList(sql, String.class);
  }

  List<String> tables() {
    return query(
        "select schemaname || '.' || tablename from pg_tables"
            + " where schemaname not in ('pg_catalog', 'information_schema') order by 1");
  }
}
