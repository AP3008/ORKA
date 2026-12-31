package io.github.ap3008.orka.spring.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.spring.OrderedRetry;
import io.github.ap3008.orka.store.postgres.internal.PostgresHoldStore;
import io.github.ap3008.orka.store.postgres.internal.PostgresSchema;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.FieldSource;
import org.mockito.Answers;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.kafka.annotation.KafkaListener;

/** G4. Starts small apps without a Kafka on a database that may have held events in it. */
@Timeout(60)
@ExtendWith(OutputCaptureExtension.class)
class UncoveredHoldsWarningTest {

  private static final String LOGGER = UncoveredHoldsWarning.class.getName();

  /** A DataSource that chooses between databases throws the second one if it has no choice. */
  static final List<Exception> FAILURES =
      List.of(new SQLException("secret", "08001"), new IllegalStateException("secret"));

  private final ApplicationContextRunner withoutDataSource =
      new ApplicationContextRunner()
          .withConfiguration(
              AutoConfigurations.of(KafkaAutoConfiguration.class, OrkaAutoConfiguration.class))
          .withPropertyValues("spring.kafka.listener.auto-startup=false");
  private final ApplicationContextRunner app =
      withoutDataSource.withConfiguration(AutoConfigurations.of(DataSourceAutoConfiguration.class));

  @Test
  void warnsOncePerGroupAndTopicThatNoOrderedRetryListenerCovers(CapturedOutput output) {
    var database = TestDatabase.create();
    PostgresSchema.migrate(database.connect());
    hold(database, "orders", "payments", 1);
    hold(database, "orders", "refunds", 2);
    hold(database, "old-orders", "payments", 3);

    app.withPropertyValues(database.settings())
        .withBean(Listeners.class)
        .run(UncoveredHoldsWarningTest::afterStartup);

    assertThat(output.getOut().lines().filter(line -> line.contains(LOGGER)))
        .hasSize(2)
        .allMatch(line -> line.contains("WARN") && line.contains("won't be retried by this app"))
        .anyMatch(line -> line.contains("group orders and topic refunds: 2."))
        .anyMatch(line -> line.contains("group old-orders and topic payments: 3."));
    assertThat(output).doesNotContain("customer", "secret");
  }

  @Test
  void countsTheKeysInTablesOfAnotherOrkaVersion(CapturedOutput output) {
    var database = TestDatabase.create();
    PostgresSchema.migrate(database.connect());
    hold(database, "orders", "payments", 2);
    database.execute(
        "alter table orka.held_event drop column record_timestamp_type,"
            + " drop column record_leader_epoch");

    app.withPropertyValues(database.settings()).run(UncoveredHoldsWarningTest::afterStartup);

    assertThat(output.getOut().lines().filter(line -> line.contains(LOGGER)))
        .singleElement()
        .asString()
        .contains("WARN", "group orders and topic payments: 2.");
  }

  /**
   * Most of these apps have nothing to do with ORKA's holds. Flyway warns by itself about a
   * PostgreSQL version that is newer than it knows.
   */
  @Test
  void saysNothingWithoutTablesThatItMayRead(CapturedOutput output) throws SQLException {
    var empty = TestDatabase.create();
    app.withPropertyValues(empty.settings()).run(UncoveredHoldsWarningTest::afterStartup);
    assertThat(empty.tables()).isEmpty();

    var forbidden = TestDatabase.create();
    PostgresSchema.migrate(forbidden.connect());
    hold(forbidden, "orders", "payments", 1);
    forbidden.execute("create role stranger login password 'stranger'");
    app.withPropertyValues(forbidden.settings())
        .withPropertyValues(
            "spring.datasource.username=stranger", "spring.datasource.password=stranger")
        .run(UncoveredHoldsWarningTest::afterStartup);

    withoutDataSource.run(UncoveredHoldsWarningTest::afterStartup);
    withoutDataSource
        .withBean("first", DataSource.class, forbidden::connect)
        .withBean("second", DataSource.class, forbidden::connect)
        .run(UncoveredHoldsWarningTest::afterStartup);

    var h2 = mock(DataSource.class, Answers.RETURNS_DEEP_STUBS);
    var metadata = h2.getConnection().getMetaData();
    when(metadata.getDatabaseProductName()).thenReturn("H2");
    withoutDataSource
        .withBean(DataSource.class, () -> h2)
        .run(UncoveredHoldsWarningTest::afterStartup);

    assertThat(output.getAll().lines().filter(line -> !line.contains(" WARN org.flywaydb.")))
        .noneMatch(line -> line.contains(LOGGER) || line.contains(" WARN "));
  }

  /** The startup thread doesn't wait for the database either. */
  @ParameterizedTest
  @FieldSource("FAILURES")
  void warnsOnceIfTheDatabaseFailsAndTheAppRunsOn(Exception failure, CapturedOutput output)
      throws SQLException {
    var release = new CountDownLatch(1);
    var broken = mock(DataSource.class);
    when(broken.getConnection())
        .thenAnswer(call -> {
          release.await();
          throw failure;
        });

    withoutDataSource
        .withBean(DataSource.class, () -> broken)
        .run(context -> {
          publishReady(context);
          release.countDown();
          awaitEnd();
          assertThat(context.isActive()).isTrue();
        });

    assertThat(output.getOut().lines().filter(line -> line.contains(LOGGER)))
        .singleElement()
        .asString()
        .contains("WARN", "could not look", failure.getClass().getName());
    assertThat(output).doesNotContain("secret");
  }

  private static void afterStartup(AssertableApplicationContext context) {
    publishReady(context);
    awaitEnd();
  }

  /** What Spring Boot does at the end of a real start. */
  private static void publishReady(AssertableApplicationContext context) {
    assertThat(context).hasNotFailed();
    var source = context.getSourceApplicationContext(ConfigurableApplicationContext.class);
    source.publishEvent(
        new ApplicationReadyEvent(new SpringApplication(), new String[0], source, Duration.ZERO));
  }

  private static void awaitEnd() {
    await()
        .until(() ->
            Thread.getAllStackTraces().keySet().stream()
                .noneMatch(thread -> thread.getName().equals("orka-startup-check")));
  }

  private static void hold(TestDatabase database, String group, String topic, int keys) {
    var store = new PostgresHoldStore(database.connect());
    for (int i = 0; i < keys; i++) {
      var partition = new GroupPartition(group, topic, i);
      byte[] key = ("customer " + i).getBytes(UTF_8);
      var event = new RawEvent(i, 1234, "CreateTime", null, key, new byte[] {9}, List.of());
      store.hold(partition, store.raiseEpoch(partition), key, event, "secret", null);
    }
  }

  static class Listeners {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders")
    void covered(String event) {}

    @KafkaListener(topics = "refunds", groupId = "orders")
    void plain(String event) {}
  }
}
