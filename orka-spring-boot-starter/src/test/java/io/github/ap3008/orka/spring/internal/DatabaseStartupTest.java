package io.github.ap3008.orka.spring.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.zaxxer.hikari.HikariDataSource;
import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.spring.OrderedRetry;
import io.github.ap3008.orka.spring.OrkaDataSource;
import java.sql.SQLException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.UnaryOperator;
import javax.sql.DataSource;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.assertj.core.util.Throwables;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.FieldSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Answers;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.flyway.autoconfigure.FlywayAutoConfiguration;
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration;
import org.springframework.boot.kafka.autoconfigure.DefaultKafkaConsumerFactoryCustomizer;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.LazyConnectionDataSourceProxy;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.transaction.support.TransactionTemplate;

/** Starts small apps without a Kafka and looks at what ORKA did to their database. */
@Timeout(60)
class DatabaseStartupTest {

  private static final List<String> ORKAS_TABLES =
      List.of(
          "orka.flyway_schema_history", "orka.held_event", "orka.held_key", "orka.partition_claim");

  private static final String UNREACHABLE =
      "jdbc:postgresql://localhost:1/none?user=sam&password=secret";

  static final List<Named<UnaryOperator<DataSource>>> PROXIES =
      List.of(
          Named.of("no proxy", pool -> pool),
          Named.of("transaction-aware proxy", TransactionAwareDataSourceProxy::new),
          Named.of(
              "lazy proxy around a transaction-aware one",
              pool ->
                  new LazyConnectionDataSourceProxy(new TransactionAwareDataSourceProxy(pool))));

  private final ApplicationContextRunner app =
      new ApplicationContextRunner()
          .withConfiguration(
              AutoConfigurations.of(
                  DataSourceAutoConfiguration.class,
                  KafkaAutoConfiguration.class,
                  OrkaAutoConfiguration.class))
          .withPropertyValues("spring.kafka.listener.auto-startup=false");

  private TestDatabase database;

  @BeforeEach
  void createDatabase() {
    database = TestDatabase.create();
  }

  /** G4. A listener that starts earlier could fail an event that ORKA can't hold yet. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void createsTheTablesBeforeAListenerStarts(boolean lazy) {
    var tablesAtStart = new CopyOnWriteArrayList<List<String>>();
    app.withPropertyValues(database.settings())
        .withPropertyValues("spring.kafka.listener.auto-startup=true")
        .withBean(
            DefaultKafkaConsumerFactoryCustomizer.class,
            () ->
                factory ->
                    factory.addPostProcessor(consumer -> {
                      tablesAtStart.add(database.tables());
                      return consumer;
                    }))
        .withBean(
            OrderedListener.class, OrderedListener::new, definition -> definition.setLazyInit(lazy))
        .run(context -> {
          context.getBean(OrderedListener.class);
          assertThat(tablesAtStart).containsExactly(ORKAS_TABLES);
        });
  }

  /**
   * Both histories contain a version 1, so sharing one would make the second fail or be skipped.
   */
  @Test
  void runsBesideTheAppsOwnFlywayAndChangesNothingTheSecondTime() {
    var withFlyway =
        app.withConfiguration(AutoConfigurations.of(FlywayAutoConfiguration.class))
            .withPropertyValues(database.settings())
            .withPropertyValues("spring.flyway.locations=classpath:own-migrations")
            .withBean(OrderedListener.class);
    var histories =
        "select 'orka ' || h::text from orka.flyway_schema_history h"
            + " union all select 'public ' || h::text from public.flyway_schema_history h order by 1";

    withFlyway.run(context -> assertThat(context).hasNotFailed());
    var first = database.query(histories);
    withFlyway.run(context -> assertThat(context).hasNotFailed());

    assertThat(database.tables())
        .containsAll(ORKAS_TABLES)
        .contains("public.flyway_schema_history", "public.transfer")
        .hasSize(ORKAS_TABLES.size() + 2);
    assertThat(first)
        .anyMatch(row -> row.startsWith("orka ") && row.contains("V1__create_tables.sql"))
        .anyMatch(row -> row.startsWith("public ") && row.contains("V1__create_transfer.sql"));
    assertThat(database.query(histories)).isEqualTo(first);
  }

  @ParameterizedTest
  @ValueSource(classes = {MarkedAndPrimary.class, MarkedNoCandidate.class, PrimaryOnly.class})
  void usesTheMarkedDataSourceThenThePrimaryOne(Class<?> dataSources) {
    var other = TestDatabase.create();
    twoDataSources(dataSources, other).run(context -> assertThat(context).hasNotFailed());

    assertThat(database.tables()).isEqualTo(ORKAS_TABLES);
    assertThat(other.tables()).isEmpty();
  }

  @Test
  void refusesToChooseBetweenEqualDataSources() {
    var other = TestDatabase.create();
    twoDataSources(Equal.class, other)
        .run(context ->
            assertRefused(context, "exactly one of these is primary: first, dataSource."));
    twoDataSources(PrimaryTwice.class, other)
        .run(context -> assertRefused(context, "exactly one of these is primary: first, second."));
    twoDataSources(MarkedTwice.class, other)
        .run(context -> assertRefused(context, "but these do: first, second."));

    assertThat(database.tables()).isEmpty();
    assertThat(other.tables()).isEmpty();
  }

  private ApplicationContextRunner twoDataSources(Class<?> dataSources, TestDatabase other) {
    return app.withUserConfiguration(dataSources)
        .withBean(Databases.class, () -> new Databases(database, other))
        .withBean(OrderedListener.class);
  }

  /** Teams run the SQL themselves, so the app's user may be allowed to do nothing else. */
  @Test
  void withoutMigrateItOnlyChecksTheTables() throws Exception {
    database.execute("create role reader login password 'reader'");
    var withoutMigrate =
        app.withPropertyValues(database.settings())
            .withPropertyValues(
                "orka.migrate=false",
                "spring.datasource.username=reader",
                "spring.datasource.password=reader",
                "spring.datasource.hikari.maximum-pool-size=1",
                "spring.datasource.hikari.connection-init-sql=set statement_timeout = '77s'")
            .withBean(OrderedListener.class);

    withoutMigrate.run(context ->
        assertRefused(
            context,
            "ORKA can't read its tables",
            "orka.migrate=false",
            "io/github/ap3008/orka/store/postgres/migration"));
    assertThat(database.tables()).isEmpty();

    var sql =
        new ClassPathResource(
            "io/github/ap3008/orka/store/postgres/migration/V1__create_tables.sql");
    database.execute("create schema orka");
    database.execute(sql.getContentAsString(UTF_8));
    withoutMigrate.run(context -> assertRefused(context, "use the tables"));

    database.execute("grant usage on schema orka to reader");
    database.execute("grant select on all tables in schema orka to reader");
    withoutMigrate.run(context -> {
      assertThat(context).hasNotFailed();
      var pool = new JdbcTemplate(context.getBean(DataSource.class));
      assertThat(pool.queryForObject("show statement_timeout", String.class)).isEqualTo("77s");
    });
    assertThat(database.tables())
        .containsExactly("orka.held_event", "orka.held_key", "orka.partition_claim");
  }

  /** G1. Without this check the app would start, and no event could be held. */
  @ParameterizedTest
  @CsvSource({
    "held_event, record_timestamp_type",
    "held_event, record_leader_epoch",
    "held_key, started_at"
  })
  void withoutMigrateItRefusesTablesThatLackAColumn(String table, String column) {
    var settings = app.withPropertyValues(database.settings()).withBean(OrderedListener.class);
    settings.run(context -> assertThat(context).hasNotFailed());
    database.execute("alter table orka." + table + " drop column " + column);

    settings
        .withPropertyValues("orka.migrate=false")
        .run(context ->
            assertRefused(
                context,
                "tables are older",
                "orka.migrate=false",
                "drop the schema 'orka'",
                "io/github/ap3008/orka/store/postgres/migration"));
  }

  /** ADR 0011. Someone may be changing the tables by hand while the app starts. */
  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void withoutMigrateItDoesNotWaitForeverForALockedTable() throws SQLException {
    var settings = app.withPropertyValues(database.settings()).withBean(OrderedListener.class);
    settings.run(context -> assertThat(context).hasNotFailed());

    try (var other = database.connect().getConnection();
        var statement = other.createStatement()) {
      other.setAutoCommit(false);
      statement.execute("lock table orka.held_key in access exclusive mode");

      settings
          .withPropertyValues("orka.migrate=false")
          .run(context -> {
            assertRefused(context, "could not check its tables", "within 5 seconds");
            assertThat(context.getStartupFailure()).hasMessageNotContaining("create");
          });
    }
  }

  @Test
  void saysWhatToDoIfTheUserMayNotCreateTheSchema() {
    database.execute("create role guest login password 'guest'");
    var asGuest =
        app.withPropertyValues(database.settings())
            .withPropertyValues(
                "spring.datasource.username=guest", "spring.datasource.password=guest")
            .withBean(OrderedListener.class);

    asGuest.run(
        context -> assertRefused(context, "may not create", "'orka'", "set orka.migrate=false"));

    database.execute("create schema orka authorization guest");
    asGuest.run(context -> assertThat(context).hasNotFailed());
    assertThat(database.tables()).isEqualTo(ORKAS_TABLES);
  }

  /** G4. A hold that disappears with the handler's transaction would lose its event. */
  @ParameterizedTest
  @FieldSource("PROXIES")
  void keepsItsWritesWhenTheSurroundingTransactionRollsBack(UnaryOperator<DataSource> proxy) {
    database.execute("create table transfer (id bigint)");
    var pool = database.connect();
    app.withBean(DataSource.class, () -> proxy.apply(pool))
        .withBean(OrderedListener.class)
        .run(context -> {
          var store = context.getBean(OrkaDatabase.class).store();
          new TransactionTemplate(new DataSourceTransactionManager(pool))
              .executeWithoutResult(transaction -> {
                new JdbcTemplate(pool).execute("insert into transfer values (1)");
                store.raiseEpoch(new GroupPartition("orders", "payments", 0));
                transaction.setRollbackOnly();
              });
        });

    assertThat(database.query("select epoch from orka.partition_claim")).containsExactly("1");
    assertThat(database.query("select id from transfer")).isEmpty();
  }

  @Test
  void leavesTheDatabaseAloneWithoutAnOrderedRetryMethod() {
    app.withPropertyValues("spring.datasource.url=" + UNREACHABLE)
        .withBean(PlainListener.class)
        .run(context -> {
          assertThat(context).hasNotFailed();
          assertThat(context.getBean(HikariDataSource.class).getHikariPoolMXBean()).isNull();
        });
  }

  @Test
  void needsADataSourceOnlyForAnOrderedRetryMethod() {
    var withoutDataSource =
        new ApplicationContextRunner()
            .withConfiguration(
                AutoConfigurations.of(KafkaAutoConfiguration.class, OrkaAutoConfiguration.class))
            .withPropertyValues("spring.kafka.listener.auto-startup=false");
    withoutDataSource
        .withBean(PlainListener.class)
        .run(context -> assertThat(context).hasNotFailed());
    withoutDataSource
        .withBean(OrderedListener.class)
        .run(context -> assertRefused(context, "has no DataSource", "spring.datasource.url"));
  }

  @Test
  void refusesAnUnreachableDatabaseWithoutShowingThePassword() {
    app.withPropertyValues(
            "spring.datasource.url=" + UNREACHABLE,
            "spring.datasource.hikari.connection-timeout=250")
        .withBean(OrderedListener.class)
        .run(context -> {
          assertRefused(context, "could not connect");
          assertThat(context.getStartupFailure())
              .extracting(Throwables::getStackTrace, InstanceOfAssertFactories.STRING)
              .doesNotContain("secret");
        });
  }

  @ParameterizedTest
  @CsvSource({"PostgreSQL, 14", "H2, 2"})
  void refusesAnotherOrTooOldDatabase(String product, int version) throws SQLException {
    var dataSource = mock(DataSource.class, Answers.RETURNS_DEEP_STUBS);
    var metadata = dataSource.getConnection().getMetaData();
    when(metadata.getDatabaseProductName()).thenReturn(product);
    when(metadata.getDatabaseMajorVersion()).thenReturn(version);

    app.withBean(DataSource.class, () -> dataSource)
        .withBean(OrderedListener.class)
        .run(context ->
            assertRefused(context, "PostgreSQL 15 or newer", "to " + product + " " + version));
  }

  /** A lazy proxy takes no connection until something uses it, so it could hide the problem. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void refusesAPoolWithOneConnection(boolean lazyProxy) {
    try (var pool = new HikariDataSource()) {
      pool.setDataSource(database.connect());
      pool.setMaximumPoolSize(1);
      pool.setConnectionTimeout(250);
      app.withBean(
              DataSource.class, () -> lazyProxy ? new LazyConnectionDataSourceProxy(pool) : pool)
          .withBean(OrderedListener.class)
          .run(context -> assertRefused(context, "two connections at once", "at least 2"));
    }

    assertThat(database.tables()).isEmpty();
  }

  /** A team that ran the SQL and then removed the setting has tables without a history. */
  @Test
  void refusesTablesThatFlywayDidNotCreate() {
    database.execute("create schema orka create table held_key (id int)");

    app.withPropertyValues(database.settings())
        .withBean(OrderedListener.class)
        .run(context -> assertRefused(context, "ORKA could not create or update its tables"));
  }

  /** The failure itself has the message, not a cause below Spring's own errors. */
  private static void assertRefused(AssertableApplicationContext context, String... words) {
    assertThat(context).hasFailed();
    assertThat(context.getStartupFailure())
        .isExactlyInstanceOf(IllegalStateException.class)
        .hasMessageContainingAll(words);
  }

  static class OrderedListener {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders")
    void handle(String event) {}
  }

  static class PlainListener {

    @KafkaListener(topics = "payments", groupId = "orders")
    void handle(String event) {}
  }

  record Databases(TestDatabase chosen, TestDatabase other) {}

  static class MarkedAndPrimary {

    @Bean
    @OrkaDataSource
    DataSource first(Databases databases) {
      return databases.chosen.connect();
    }

    @Bean
    @Primary
    DataSource second(Databases databases) {
      return databases.other.connect();
    }
  }

  static class MarkedNoCandidate {

    @Bean(autowireCandidate = false)
    @OrkaDataSource
    DataSource first(Databases databases) {
      return databases.chosen.connect();
    }

    @Bean
    DataSource second(Databases databases) {
      return databases.other.connect();
    }
  }

  static class PrimaryOnly {

    @Bean
    @Primary
    DataSource first(Databases databases) {
      return databases.chosen.connect();
    }

    @Bean
    DataSource second(Databases databases) {
      return databases.other.connect();
    }
  }

  /** One has the name that Spring Boot gives its own, which must not count as a choice. */
  static class Equal {

    @Bean
    DataSource first(Databases databases) {
      return databases.chosen.connect();
    }

    @Bean
    DataSource dataSource(Databases databases) {
      return databases.other.connect();
    }
  }

  static class PrimaryTwice {

    @Bean
    @Primary
    DataSource first(Databases databases) {
      return databases.chosen.connect();
    }

    @Bean
    @Primary
    DataSource second(Databases databases) {
      return databases.other.connect();
    }
  }

  static class MarkedTwice {

    @Bean
    @OrkaDataSource
    @Primary
    DataSource first(Databases databases) {
      return databases.chosen.connect();
    }

    @Bean
    @OrkaDataSource
    DataSource second(Databases databases) {
      return databases.other.connect();
    }
  }
}
