package io.github.ap3008.orka.spring.internal;

import io.github.ap3008.orka.spring.OrkaDataSource;
import io.github.ap3008.orka.store.postgres.internal.PostgresHoldStore;
import io.github.ap3008.orka.store.postgres.internal.PostgresSchema;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;
import java.util.Objects;
import javax.sql.DataSource;
import org.apache.commons.logging.LogFactory;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.BeanFactoryUtils;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.NoSuchBeanDefinitionException;
import org.springframework.beans.factory.NoUniqueBeanDefinitionException;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.core.log.LogAccessor;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.util.ClassUtils;
import org.springframework.util.function.SingletonSupplier;

/**
 * ORKA's place in the application's PostgreSQL. Nothing looks for a database or connects to one
 * until {@link #store} or {@link #existingStore} is called.
 */
final class OrkaDatabase {

  private static final LogAccessor LOG = new LogAccessor(LogFactory.getLog(OrkaDatabase.class));
  private static final int OLDEST_VERSION = 15;
  private static final int TIMEOUT_SECONDS = 5;
  private static final String INSUFFICIENT_PRIVILEGE = "42501";
  private static final String UNDEFINED_TABLE = "42P01";
  private static final String UNDEFINED_COLUMN = "42703";
  private static final String SQL_FILES =
      "the SQL files in io/github/ap3008/orka/store/postgres/migration of the orka-store-postgres"
          + " jar";
  private static final String RUN_THE_SQL =
      "create the schema 'orka', run " + SQL_FILES + " in the order of their versions";

  private final ListableBeanFactory beans;
  private final boolean migrate;
  private final SingletonSupplier<PostgresHoldStore> store = SingletonSupplier.of(this::open);

  OrkaDatabase(ListableBeanFactory beans, boolean migrate) {
    this.beans = beans;
    this.migrate = migrate;
  }

  /**
   * The store, whose tables exist. The first call connects, and creates or checks the tables.
   *
   * @throws IllegalStateException if ORKA can't use the application's database, with a message that
   *     says what to do
   */
  PostgresHoldStore store() {
    return store.obtain();
  }

  /**
   * The store, or null if there is none to look into: no DataSource or no clear choice, another or
   * too old database, no table {@code held_key}, or no right to read it. Creates nothing. The
   * tables may be of another version of ORKA, so this is only for {@link
   * PostgresHoldStore#countHolds}.
   *
   * @throws SQLException if the database failed, so that nobody knows
   */
  @Nullable PostgresHoldStore existingStore() throws SQLException {
    DataSource dataSource;
    try {
      dataSource = findDataSource();
    } catch (IllegalStateException e) {
      LOG.debug(e, "This app has no DataSource for ORKA");
      return null;
    }
    dataSource = withoutSpringsTransactions(dataSource);
    try (var connection = dataSource.getConnection()) {
      if (!isSupported(connection.getMetaData())) {
        LOG.debug("This app's database is not one that ORKA supports");
        return null;
      }
      read(connection, "select from orka.held_key limit 0");
      return new PostgresHoldStore(dataSource);
    } catch (SQLException e) {
      if (isMissingOrForbidden(e)) {
        LOG.debug(e, "This app's database has no held keys that it may read");
        return null;
      }
      throw e;
    }
  }

  private PostgresHoldStore open() {
    DataSource dataSource;
    try {
      dataSource = withoutSpringsTransactions(findDataSource());
      try (var connection = dataSource.getConnection()) {
        checkVersion(connection);
        if (migrate) {
          checkSecondConnection(dataSource);
        } else {
          checkTables(connection);
        }
      }
    } catch (SQLException e) {
      throw new IllegalStateException("ORKA could not connect to its database.", e);
    }
    if (migrate) {
      createTables(dataSource);
    }
    return new PostgresHoldStore(dataSource, beans.getBean(OrkaMetrics.class));
  }

  private DataSource findDataSource() {
    var marked =
        BeanFactoryUtils.beanNamesForAnnotationIncludingAncestors(beans, OrkaDataSource.class);
    if (marked.length > 1) {
      throw new IllegalStateException(
          "Only one DataSource can have @OrkaDataSource, but these do: "
              + String.join(", ", marked)
              + ".");
    }
    if (marked.length == 1) {
      return beans.getBean(marked[0], DataSource.class);
    }
    try {
      return beans.getBean(DataSource.class);
    } catch (NoUniqueBeanDefinitionException e) {
      var all = BeanFactoryUtils.beanNamesForTypeIncludingAncestors(beans, DataSource.class);
      throw new IllegalStateException(
          "ORKA doesn't know which DataSource to use, because not exactly one of these is primary: "
              + String.join(", ", all)
              + ". Mark one with @OrkaDataSource.",
          e);
    } catch (NoSuchBeanDefinitionException e) {
      throw new IllegalStateException(
          "ORKA needs a PostgreSQL database, but the application has no DataSource. Set"
              + " spring.datasource.url or define a DataSource bean.",
          e);
    }
  }

  /**
   * Goes behind every proxy that would hand out the connection of the caller's transaction. ORKA's
   * writes would be undone together with that transaction.
   */
  private static DataSource withoutSpringsTransactions(DataSource dataSource) throws SQLException {
    if (!ClassUtils.isPresent(
        "org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy",
        OrkaDatabase.class.getClassLoader())) {
      return dataSource;
    }
    var result = dataSource;
    while (result.isWrapperFor(TransactionAwareDataSourceProxy.class)) {
      var proxy = result.unwrap(TransactionAwareDataSourceProxy.class);
      result = Objects.requireNonNull(proxy.getTargetDataSource());
    }
    return result;
  }

  private static void checkVersion(Connection connection) throws SQLException {
    var database = connection.getMetaData();
    if (!isSupported(database)) {
      throw new IllegalStateException(
          "ORKA needs PostgreSQL %d or newer, but its DataSource connects to %s %d. To use another database, mark its DataSource with @OrkaDataSource."
              .formatted(
                  OLDEST_VERSION,
                  database.getDatabaseProductName(),
                  database.getDatabaseMajorVersion()));
    }
  }

  private static boolean isSupported(DatabaseMetaData database) throws SQLException {
    return database.getDatabaseProductName().equals("PostgreSQL")
        && database.getDatabaseMajorVersion() >= OLDEST_VERSION;
  }

  /**
   * Flyway needs two connections at once. Without this check, its error wouldn't say so. A lazy
   * proxy connects only when its connection is used, so this reads the metadata.
   */
  private static void checkSecondConnection(DataSource dataSource) {
    try (var second = dataSource.getConnection()) {
      second.getMetaData();
    } catch (SQLException e) {
      throw new IllegalStateException(
          "ORKA needs two connections at once to create its tables, but got only one. Allow the"
              + " connection pool at least 2 connections, or "
              + RUN_THE_SQL
              + " and set orka.migrate=false.",
          e);
    }
  }

  /** The timeout belongs to this statement, so the pooled connection keeps its own settings. */
  private static void read(Connection connection, String sql) throws SQLException {
    try (var statement = connection.createStatement()) {
      statement.setQueryTimeout(TIMEOUT_SECONDS);
      statement.execute(sql);
    }
  }

  private static boolean isMissingOrForbidden(SQLException e) {
    return UNDEFINED_TABLE.equals(e.getSQLState())
        || INSUFFICIENT_PRIVILEGE.equals(e.getSQLState());
  }

  /**
   * Reads the newest columns, so that tables made by an older version are noticed at startup and
   * not when the first event can't be held.
   */
  private static void checkTables(Connection connection) {
    try {
      read(
          connection,
          "select started_at, record_timestamp_type, record_leader_epoch"
              + " from orka.partition_claim, orka.held_key, orka.held_event limit 0");
    } catch (SQLException e) {
      if (UNDEFINED_COLUMN.equals(e.getSQLState())) {
        throw new IllegalStateException(
            "ORKA's tables are older than this version of ORKA, and orka.migrate=false keeps it from"
                + " updating them. Run those of "
                + SQL_FILES
                + " that are newer than the tables, in the order of their versions. Tables from"
                + " before version 0.1 can't be updated: drop the schema 'orka', which deletes every"
                + " held event, create it again and run all of the files.",
            e);
      }
      if (isMissingOrForbidden(e)) {
        throw new IllegalStateException(
            "ORKA can't read its tables, and orka.migrate=false keeps it from creating them. Either "
                + RUN_THE_SQL
                + " and let the application's database user use the tables, or remove"
                + " orka.migrate=false.",
            e);
      }
      throw new IllegalStateException(
          "ORKA could not check its tables in the schema 'orka'. Either the connection failed, or"
              + " PostgreSQL didn't answer within %d seconds, for example because another session has locked a table."
                  .formatted(TIMEOUT_SECONDS),
          e);
    }
  }

  private static void createTables(DataSource dataSource) {
    try {
      PostgresSchema.migrate(dataSource);
    } catch (RuntimeException e) {
      if (NestedExceptionUtils.getMostSpecificCause(e) instanceof SQLException cause
          && INSUFFICIENT_PRIVILEGE.equals(cause.getSQLState())) {
        throw new IllegalStateException(
            "The application's database user may not create ORKA's tables. Either create a schema"
                + " 'orka' that belongs to this user, or "
                + RUN_THE_SQL
                + " and set orka.migrate=false.",
            e);
      }
      throw new IllegalStateException(
          "ORKA could not create or update its tables in the schema 'orka'.", e);
    }
  }
}
