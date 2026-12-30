package io.github.ap3008.orka.spring.internal;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.stream.Collectors.toSet;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.ap3008.orka.core.internal.LeaseStore.Lease;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.core.testing.TestVersions;
import io.github.ap3008.orka.spring.OrderedRetry;
import io.github.ap3008.orka.store.postgres.internal.PostgresHoldStore;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Failed events are held and everything else carries on, on real Kafka and PostgreSQL. ORKA's
 * workers retry in the background, always in vain, so these tests look only at what happens on the
 * consumer threads. {@link WorkerTest} covers the workers.
 */
@Timeout(180)
@ExtendWith(OutputCaptureExtension.class)
class HoldTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(60);
  private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");
  private static final PostgreSQLContainer POSTGRES = TestVersions.postgres();

  /** Also the name of the consumer group. */
  private String topic;

  @BeforeAll
  static void startContainers() {
    Startables.deepStart(KAFKA, POSTGRES).join();
  }

  @AfterAll
  static void stopContainers() {
    KAFKA.stop();
    POSTGRES.stop();
  }

  @BeforeEach
  void nameTopic() {
    topic = "t" + UUID.randomUUID();
  }

  /** G1 and G3. */
  @ParameterizedTest
  @CsvSource({
    "RECORD, java.lang.IllegalStateException",
    "BATCH, java.lang.IllegalStateException",
    "RECORD, java.lang.ClassCastException",
    "BATCH, java.lang.ClassCastException"
  })
  void holdsTheFailedCustomerAndHandlesTheOthers(String ackMode, String failure) throws Exception {
    createTopic(1);
    var notText = "fail deposit \u00ff".getBytes(ISO_8859_1);
    send(0, "sam", notText);
    send(0, "priya", "deposit");
    send(0, "sam", "withdrawal");

    try (var app = start("spring.kafka.listener.ack-mode=" + ackMode, "failure=" + failure)) {
      await().atMost(TIMEOUT).until(() -> held().size() == 2);
      awaitProgress(0, 3);

      assertThat(runs(app)).containsExactly("0 sam fail deposit \ufffd", "0 priya deposit");
      assertThat(held()).containsExactly("0 fail deposit \\377", "0 withdrawal");
      assertThat(query("select last_error from orka.held_event where topic = ? and attempts > 0"))
          .containsExactly(failure + ": boom");

      var event = claim().event();
      assertThat(event.position()).isZero();
      assertThat(event.key()).isEqualTo("sam".getBytes(UTF_8));
      assertThat(event.value()).isEqualTo(notText);
      assertThat(event.headers()).extracting(RawEvent.Header::name).containsExactly("trace");
      assertThat(event.headers().getFirst().value()).isEqualTo("abc".getBytes(UTF_8));
    }
  }

  /** The speed for healthy customers depends on this (B3). */
  @ParameterizedTest
  @ValueSource(strings = {"RECORD", "BATCH"})
  void healthyEventsNeverTouchTheDatabase(String ackMode) throws Exception {
    createTopic(1);
    try (var app = start("spring.kafka.listener.ack-mode=" + ackMode)) {
      send(0, "sam", "fail deposit");
      awaitProgress(0, 1);
      var database = app.getBean(WatchedDatabase.class);
      assertThat(database.statements.getAndSet(0)).isPositive();

      for (int i = 0; i < 20; i++) {
        send(0, "customer " + i, "deposit");
      }
      awaitProgress(0, 21);

      assertThat(runs(app)).hasSize(21);
      assertThat(database.statements).hasValue(0);
    }
  }

  /**
   * G2: the next owner loads the holds before it handles anything. Moving progress back to the held
   * event is what a crash right after holding it looks like, so Kafka delivers it again.
   */
  @ParameterizedTest
  @ValueSource(strings = {"RECORD", "BATCH"})
  void customersStayOnHoldAfterARestart(String ackMode) throws Exception {
    createTopic(1);
    var setting = "spring.kafka.listener.ack-mode=" + ackMode;
    send(0, "sam", "fail deposit");
    try (var app = start(setting)) {
      awaitProgress(0, 1);
    }
    try (var admin = Admin.create(kafka())) {
      var start = Map.of(new TopicPartition(topic, 0), new OffsetAndMetadata(0));
      admin.alterConsumerGroupOffsets(topic, start).all().get();
    }

    send(0, "sam", "withdrawal");
    send(0, "priya", "deposit");
    try (var app = start(setting)) {
      awaitProgress(0, 3);

      assertThat(runs(app)).containsExactly("0 priya deposit");
      assertThat(held()).containsExactly("0 fail deposit", "0 withdrawal");
    }
  }

  /** G2 and G3, with one listener object that serves three threads. */
  @ParameterizedTest
  @ValueSource(strings = {"RECORD", "BATCH"})
  void eachPartitionKeepsItsOwnHolds(String ackMode) throws Exception {
    createTopic(6);
    try (var app =
        start("spring.kafka.listener.concurrency=3", "spring.kafka.listener.ack-mode=" + ackMode)) {
      awaitTwoPartitionsOnEachThread(app);
      for (int partition = 0; partition < 6; partition++) {
        send(partition, "sam", partition % 2 == 0 ? "fail deposit" : "deposit");
        send(partition, "sam", "withdrawal");
      }
      for (int partition = 0; partition < 6; partition++) {
        awaitProgress(partition, 2);
      }

      assertThat(held())
          .containsExactly(
              "0 fail deposit",
              "0 withdrawal",
              "2 fail deposit",
              "2 withdrawal",
              "4 fail deposit",
              "4 withdrawal");
      assertThat(runs(app))
          .containsExactlyInAnyOrder(
              "0 sam fail deposit",
              "1 sam deposit",
              "1 sam withdrawal",
              "2 sam fail deposit",
              "3 sam deposit",
              "3 sam withdrawal",
              "4 sam fail deposit",
              "5 sam deposit",
              "5 sam withdrawal");
      var threads = app.getBean(App.class).runs.stream().map(Run::thread).collect(toSet());
      assertThat(threads).hasSize(3);
    }
  }

  /**
   * G1 and G2 in the fallback. The handler doesn't run again while the database is down, because
   * the customer may already be on hold (ADR 0008). The database fails with an exception for which
   * Spring's own error handler would drop the event at once.
   */
  @ParameterizedTest
  @CsvSource({"RECORD, true", "RECORD, false", "BATCH, true", "BATCH, false"})
  void offersTheSameEventAgainUntilItIsHeld(
      String ackMode, boolean syncCommits, CapturedOutput output) throws Exception {
    createTopic(1);
    try (var app =
        start(
            "spring.kafka.listener.ack-mode=" + ackMode,
            "sync-commits=" + syncCommits,
            "own-error-handler=true")) {
      var bean = app.getBean(App.class);
      var database = app.getBean(WatchedDatabase.class);
      var container =
          app.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer("payments");
      send(0, "priya", "first");
      awaitProgress(0, 1);

      database.down = true;
      send(0, "priya", "second");
      send(0, "sam", "fail deposit");
      send(0, "priya", "third");
      await().atMost(TIMEOUT).until(() -> database.refusals.size() >= 3);

      assertThat(runs(app))
          .containsExactly("0 priya first", "0 priya second", "0 sam fail deposit");
      assertThat(database.refusals.get(2) - database.refusals.get(1))
          .isGreaterThanOrEqualTo(TimeUnit.SECONDS.toNanos(1));
      awaitProgress(0, 2);

      container.pause();
      await().atMost(TIMEOUT).until(container::isContainerPaused);
      assertThat(progress(0)).isEqualTo(2);

      database.down = false;
      container.resume();
      awaitProgress(0, 4);
      assertThat(held()).containsExactly("0 fail deposit");
      assertThat(runs(app))
          .containsExactly(
              "0 priya first",
              "0 priya second",
              "0 sam fail deposit",
              "0 sam fail deposit",
              "0 priya third");
      assertThat(bean.skipped).isEmpty();
    }
    assertThat(output)
        .contains("ORKA replaces the error handler " + DefaultErrorHandler.class.getName())
        .containsOnlyOnce("ORKA could not finish the event at position 2 of " + topic + "-0")
        .doesNotContain("customer data of", "fail deposit", "boom");
  }

  /** G1: an event that is neither handled nor held arrives again after a restart. */
  @ParameterizedTest
  @ValueSource(strings = {"RECORD", "BATCH"})
  void stopsDuringAFallbackWithoutLosingTheEvent(String ackMode) throws Exception {
    createTopic(1);
    var setting = "spring.kafka.listener.ack-mode=" + ackMode;
    try (var app = start(setting)) {
      send(0, "priya", "first");
      awaitProgress(0, 1);
      var database = app.getBean(WatchedDatabase.class);
      database.down = true;
      send(0, "sam", "fail deposit");
      send(0, "sam", "withdrawal");
      await().atMost(TIMEOUT).until(() -> database.refusals.size() >= 2);
    }
    assertThat(progress(0)).isEqualTo(1);
    assertThat(held()).isEmpty();

    try (var restarted = start(setting)) {
      awaitProgress(0, 3);
      assertThat(runs(restarted)).containsExactly("0 sam fail deposit");
      assertThat(held()).containsExactly("0 fail deposit", "0 withdrawal");
    }
  }

  /** G2: the holds may have changed while another instance had the partition. */
  @ParameterizedTest
  @ValueSource(strings = {"classic", "consumer"})
  void takesOverAgainWhenAPartitionComesBack(String protocol) throws Exception {
    createTopic(2);
    var setting = "spring.kafka.consumer.properties[group.protocol]=" + protocol;
    try (var first = start(setting)) {
      send(0, "sam", "first");
      send(1, "sam", "first");
      awaitProgress(0, 1);
      awaitProgress(1, 1);
      var ownedByFirst = first.getBean(App.class).assigned;

      int moved;
      try (var second = start(setting)) {
        var ownedBySecond = second.getBean(App.class).assigned;
        await().atMost(TIMEOUT).until(() -> ownedByFirst.size() == 1 && ownedBySecond.size() == 1);
        moved = ownedBySecond.iterator().next().partition();
        send(moved, "sam", "fail deposit");
        awaitProgress(moved, 2);
        assertThat(runs(second)).containsExactly(moved + " sam fail deposit");
      }
      await().atMost(TIMEOUT).until(() -> ownedByFirst.size() == 2);
      send(moved, "sam", "withdrawal");
      awaitProgress(moved, 3);

      assertThat(runs(first)).containsExactlyInAnyOrder("0 sam first", "1 sam first");
      assertThat(held()).containsExactly(moved + " fail deposit", moved + " withdrawal");
    }
  }

  /** G1 and G2: a slow old owner can take over after this one, although Kafka chose this one. */
  @Test
  void takesOverAgainWhenAnotherOwnerDidButKafkaKeepsThePartitionHere() throws Exception {
    createTopic(1);
    try (var app = start()) {
      send(0, "sam", "fail deposit");
      awaitProgress(0, 1);
      new JdbcTemplate(database())
          .update("update orka.partition_claim set epoch = epoch + 1 where topic = ?", topic);

      send(0, "sam", "withdrawal");
      send(0, "priya", "deposit");
      awaitProgress(0, 3);

      assertThat(runs(app)).containsExactly("0 sam fail deposit", "0 priya deposit");
      assertThat(held()).containsExactly("0 fail deposit", "0 withdrawal");
      assertThat(query("select epoch from orka.partition_claim where topic = ?"))
          .containsExactly("3");
    }
  }

  /** Otherwise the first thread to join the group could handle every event alone. */
  private static void awaitTwoPartitionsOnEachThread(ConfigurableApplicationContext app) {
    var container =
        (ConcurrentMessageListenerContainer<?, ?>)
            app.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer("payments");
    await()
        .atMost(TIMEOUT)
        .until(() ->
            container.getContainers().stream()
                    .filter(child -> child.getAssignedPartitions().size() == 2)
                    .count()
                == 3);
  }

  private Lease claim() {
    var store = new PostgresHoldStore(database());
    return await()
        .atMost(TIMEOUT)
        .until(() -> store.claim(topic, topic, Duration.ofSeconds(30)), Objects::nonNull);
  }

  private void createTopic(int partitions) throws Exception {
    try (var admin = Admin.create(kafka())) {
      admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
    }
  }

  private void send(int partition, String key, String value) throws Exception {
    send(partition, key, value.getBytes(UTF_8));
  }

  private void send(int partition, String key, byte[] value) throws Exception {
    var trace = new RecordHeader("trace", "abc".getBytes(UTF_8));
    try (var producer =
        new KafkaProducer<>(kafka(), new StringSerializer(), new ByteArraySerializer())) {
      producer.send(new ProducerRecord<>(topic, partition, key, value, List.of(trace))).get();
    }
  }

  private void awaitProgress(int partition, long expected) {
    await().atMost(TIMEOUT).until(() -> progress(partition) == expected);
  }

  /** The position saved in Kafka, or -1 if there is none. */
  private long progress(int partition) throws Exception {
    try (var admin = Admin.create(kafka())) {
      var saved =
          admin
              .listConsumerGroupOffsets(topic)
              .partitionsToOffsetAndMetadata()
              .get()
              .get(new TopicPartition(topic, partition));
      return saved == null ? -1 : saved.offset();
    }
  }

  private static Map<String, Object> kafka() {
    return Map.of("bootstrap.servers", KAFKA.getBootstrapServers());
  }

  /** The partition and value of every stored event, in order. */
  private List<String> held() {
    return query(
        "select partition || ' ' || encode(record_value, 'escape') from orka.held_event"
            + " where topic = ? order by partition, record_offset");
  }

  private List<String> query(String sql) {
    return new JdbcTemplate(database()).queryForList(sql, String.class, topic);
  }

  private static DataSource database() {
    return new DriverManagerDataSource(
        POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
  }

  private ConfigurableApplicationContext start(String... settings) {
    var common =
        Stream.of(
            "topic=" + topic,
            "failure=java.lang.IllegalStateException",
            "spring.datasource.url=" + POSTGRES.getJdbcUrl(),
            "spring.datasource.username=" + POSTGRES.getUsername(),
            "spring.datasource.password=" + POSTGRES.getPassword(),
            "spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
            "spring.kafka.consumer.auto-offset-reset=earliest");
    var properties = Stream.concat(common, Stream.of(settings)).toArray(String[]::new);
    return new SpringApplicationBuilder(App.class).properties(properties).run();
  }

  private static List<String> runs(ConfigurableApplicationContext app) {
    return app.getBean(App.class).runs.stream().map(Run::text).toList();
  }

  private static boolean onWorker() {
    return Thread.currentThread().getName().startsWith("orka-");
  }

  record Run(String text, String thread) {}

  /**
   * Counts the statements of the application and of ORKA, but not those of the workers. Can fail
   * like a broken database.
   */
  static class WatchedDatabase extends DelegatingDataSource {

    final AtomicInteger statements = new AtomicInteger();
    final List<Long> refusals = new CopyOnWriteArrayList<>();
    final AtomicInteger workerRefusals = new AtomicInteger();
    volatile boolean down;

    WatchedDatabase(DataSource original) {
      super(original);
    }

    @Override
    public Connection getConnection() throws SQLException {
      if (down) {
        if (onWorker()) {
          workerRefusals.incrementAndGet();
        } else {
          refusals.add(System.nanoTime());
        }
        throw new ClassCastException("customer data of sam");
      }
      var original = super.getConnection();
      return (Connection)
          Proxy.newProxyInstance(
              getClass().getClassLoader(),
              new Class<?>[] {Connection.class},
              (proxy, method, arguments) -> {
                if (method.getName().endsWith("Statement") && !onWorker()) {
                  statements.incrementAndGet();
                }
                try {
                  return method.invoke(original, arguments);
                } catch (InvocationTargetException e) {
                  throw e.getCause();
                }
              });
    }
  }

  /** Its handler fails for every event whose value starts with "fail". */
  @SpringBootConfiguration
  @EnableAutoConfiguration
  static class App {

    final List<Run> runs = new CopyOnWriteArrayList<>();

    /** The partitions that the application's own rebalance listener knows about. */
    final Set<TopicPartition> assigned = ConcurrentHashMap.newKeySet();

    /** What the application's own error handler has given up on. */
    final List<ConsumerRecord<?, ?>> skipped = new CopyOnWriteArrayList<>();

    @Value("${failure}")
    Class<? extends RuntimeException> failure;

    @Bean
    static BeanPostProcessor watchDatabase() {
      return new BeanPostProcessor() {
        @Override
        public Object postProcessAfterInitialization(Object bean, String beanName) {
          return bean instanceof DataSource database ? new WatchedDatabase(database) : bean;
        }
      };
    }

    @Bean
    @ConditionalOnProperty("own-error-handler")
    DefaultErrorHandler ownErrorHandler() {
      return new DefaultErrorHandler((record, thrown) -> skipped.add(record));
    }

    @Bean
    ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>>
        ownSettings(@Value("${sync-commits:true}") boolean syncCommits) {
      return container -> {
        container.getContainerProperties().setSyncCommits(syncCommits);
        container
            .getContainerProperties()
            .setConsumerRebalanceListener(
                new ConsumerRebalanceListener() {
                  @Override
                  public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    assigned.addAll(partitions);
                  }

                  @Override
                  public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    assigned.removeAll(partitions);
                  }
                });
      };
    }

    @OrderedRetry
    @KafkaListener(id = "payments", groupId = "${topic}", topics = "${topic}")
    void handle(ConsumerRecord<String, String> record) throws Exception {
      var text = record.partition() + " " + record.key() + " " + record.value();
      if (!onWorker()) {
        runs.add(new Run(text, Thread.currentThread().getName()));
      }
      if (record.value().startsWith("fail")) {
        throw failure.getConstructor(String.class).newInstance("boom");
      }
    }
  }
}
