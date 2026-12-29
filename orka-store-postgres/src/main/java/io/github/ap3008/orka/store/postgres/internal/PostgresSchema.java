package io.github.ap3008.orka.store.postgres.internal;

import javax.sql.DataSource;
import org.flywaydb.core.Flyway;

/**
 * ORKA's tables. They live in a schema of their own, together with their migration history, so the
 * application's tables and its own Flyway setup are never touched.
 */
public final class PostgresSchema {

  private PostgresSchema() {}

  /**
   * Creates or updates the tables. Several instances may call this at the same time. Needs two
   * connections at once.
   */
  public static void migrate(DataSource dataSource) {
    Flyway.configure(PostgresSchema.class.getClassLoader())
        .dataSource(dataSource)
        .schemas("orka")
        .locations("classpath:io/github/ap3008/orka/store/postgres/migration")
        .load()
        .migrate();
  }
}
