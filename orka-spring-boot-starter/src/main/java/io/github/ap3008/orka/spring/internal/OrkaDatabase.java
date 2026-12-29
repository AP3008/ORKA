package io.github.ap3008.orka.spring.internal;

import io.github.ap3008.orka.spring.OrkaDataSource;
import io.github.ap3008.orka.store.postgres.internal.PostgresHoldStore;
import io.github.ap3008.orka.store.postgres.internal.PostgresSchema;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.stream.Collectors;
import javax.sql.DataSource;
import org.springframework.beans.factory.BeanFactoryUtils;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.NoSuchBeanDefinitionException;
import org.springframework.beans.factory.NoUniqueBeanDefinitionException;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.util.ClassUtils;
import org.springframework.util.function.SingletonSupplier;

/**
 * ORKA's place in the application's PostgreSQL. Nothing looks for a database or connects to one
 * until {@link #store} is called.
 */
final class OrkaDatabase {

  private static final int OLDEST_VERSION = 15;
  private static final String INSUFFICIENT_PRIVILEGE = "42501";
  private static final String RUN_THE_SQL =
      "create the schema 'orka', run the SQL files in io/github/ap3008/orka/store/postgres/migration"
          + " of the orka-store-postgres jar in the order of their versions";

  private final ListableBeanFactory beans;
  private final ObjectProvider<DataSource> marked;
  private final boolean migrate;
  private final SingletonSupplier<PostgresHoldStore> store = SingletonSupplier.of(this::open);

  /**
   * @param marked the {@code DataSource} beans with {@link OrkaDataSource}
   */
  OrkaDatabase(ListableBeanFactory beans, ObjectProvider<DataSource> marked, boolean migrate) {
    this.beans = beans;
    this.marked = marked;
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
    return new PostgresHoldStore(dataSource);
  }

  private DataSource findDataSource() {
    var candidates = marked.stream().toList();
    if (candidates.size() > 1) {
      var names =
          BeanFactoryUtils.beansOfTypeIncludingAncestors(beans, DataSource.class)
              .entrySet()
              .stream()
              .filter(bean -> candidates.contains(bean.getValue()))
              .map(bean -> bean.getKey())
              .collect(Collectors.joining(", "));
      throw new IllegalStateException(
          "Only one DataSource can have @OrkaDataSource, but these do: " + names + ".");
    }
    if (!candidates.isEmpty()) {
      return candidates.get(0);
    }
    try {
      return beans.getBean(DataSource.class);
    } catch (NoUniqueBeanDefinitionException e) {
      var names = Objects.requireNonNull(e.getBeanNamesFound());
      throw new IllegalStateException(
          "ORKA doesn't know which DataSource to use, because none of these is primary: "
              + String.join(", ", names)
              + ". Mark one with @OrkaDataSource.",
          e);
    } catch (NoSuchBeanDefinitionException e) {
      throw new IllegalStateException(
          "@OrderedRetry needs a PostgreSQL database, but the application has no DataSource. Set"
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
    var product = database.getDatabaseProductName();
    int version = database.getDatabaseMajorVersion();
    if (!product.equals("PostgreSQL") || version < OLDEST_VERSION) {
      throw new IllegalStateException(
          "ORKA needs PostgreSQL %d or newer, but its DataSource connects to %s %d. To use another database, mark its DataSource with @OrkaDataSource."
              .formatted(OLDEST_VERSION, product, version));
    }
  }

  /** Flyway needs two connections at once. Without this check, its error wouldn't say so. */
  private static void checkSecondConnection(DataSource dataSource) {
    try {
      dataSource.getConnection().close();
    } catch (SQLException e) {
      throw new IllegalStateException(
          "ORKA needs two connections at once to create its tables, but got only one. Allow the"
              + " connection pool at least 2 connections, or "
              + RUN_THE_SQL
              + " and set orka.migrate=false.",
          e);
    }
  }

  private static void checkTables(Connection connection) {
    try (var statement = connection.createStatement()) {
      statement.execute("select from orka.partition_claim, orka.held_key, orka.held_event limit 0");
    } catch (SQLException e) {
      throw new IllegalStateException(
          "ORKA can't read its tables, and orka.migrate=false keeps it from creating them. Either "
              + RUN_THE_SQL
              + " and let the application's database user use the tables, or remove"
              + " orka.migrate=false.",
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
      throw e;
    }
  }
}
