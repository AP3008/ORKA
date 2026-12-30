package io.github.ap3008.orka.spring.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.ap3008.orka.core.testing.OrderChecker;
import io.github.ap3008.orka.core.testing.OrderChecker.Event;
import io.github.ap3008.orka.core.testing.OrderChecker.Run;
import io.github.ap3008.orka.core.testing.TestVersions;
import io.github.ap3008.orka.spring.OrderedRetry;
import io.github.ap3008.orka.spring.OrkaOperations;
import java.net.ServerSocket;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Timeout(120)
@ExtendWith(OutputCaptureExtension.class)
class FallbackTest {
  private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");
  private static final PostgreSQLContainer POSTGRES = TestVersions.postgres();
  private static final Duration TIMEOUT = Duration.ofSeconds(30);

  private final String topic = "t" + UUID.randomUUID();
  private final List<Event> sent = new ArrayList<>();
  private ConfigurableApplicationContext context;
  private App app;
  private OrkaOperations operations;
  private KafkaProducer<String, String> producer;

  @BeforeAll
  static void startContainers() throws Exception {
    try (var port = new ServerSocket(0)) {
      POSTGRES.setPortBindings(List.of(port.getLocalPort() + ":5432"));
    }
    Startables.deepStart(KAFKA, POSTGRES).join();
  }

  @AfterAll
  static void stopContainers() {
    KAFKA.stop();
    POSTGRES.stop();
  }

  @BeforeEach
  void start() throws Exception {
    Map<String, Object> config = Map.of("bootstrap.servers", KAFKA.getBootstrapServers());
    try (var admin = Admin.create(config)) {
      admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
    }
    producer = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer());
    context =
        new SpringApplicationBuilder(App.class)
            .properties(
                "topic=" + topic,
                "spring.datasource.url=" + POSTGRES.getJdbcUrl(),
                "spring.datasource.username=" + POSTGRES.getUsername(),
                "spring.datasource.password=" + POSTGRES.getPassword(),
                "spring.datasource.hikari.connection-timeout=1000",
                "spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "spring.kafka.consumer.auto-offset-reset=earliest",
                "spring.kafka.consumer.properties[max.poll.interval.ms]=10000")
            .run();
    app = context.getBean(App.class);
    operations = context.getBean(OrkaOperations.class);
    await().atMost(TIMEOUT).until(() -> app.assignments.get() == 1);
  }

  @AfterEach
  void close() {
    if (context != null) context.close();
    if (producer != null) producer.close();
  }

  /** G1, G2, G3 and G5. */
  @Test
  void healthyEventsRunAndAFailureWaitsLongerThanThePollIntervalWithoutRebalancing(
      CapturedOutput output) throws Exception {
    send("priya");
    awaitSuccess(0);
    stopPostgres();
    try {
      send("priya");
      awaitSuccess(1);
      send("sam");
      send("sam");
      send("priya");
      awaitFallback(output, 2);
      await().during(Duration.ofSeconds(11)).atMost(TIMEOUT).until(() -> app.runs.size() == 3);
    } finally {
      startPostgres();
    }
    awaitSuccess(4);
    assertThat(app.assignments).hasValue(1);
    assertThat(app.revocations).hasValue(0);
    var hold = operations.list(topic, topic, false, null, 1).getFirst();
    assertThat(hold.heldEvents()).isEqualTo(2);
    assertThat(hold.attempts()).isOne();
    assertThat(output)
        .containsOnlyOnce("ORKA could not finish the event at position 2 of " + topic)
        .containsOnlyOnce("ORKA fallback ended for " + topic + "-0")
        .doesNotContain(
            "Record in retry and not yet recovered", "Error handler threw an exception");
    drainAndCheckOrder();
  }

  /** G2. The first event requires takeover. Later events for a held key require a check. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void waitsForTakeoverOrAnExistingHoldBeforeCallingTheHandler(
      boolean takeover, CapturedOutput output) throws Exception {
    if (!takeover) {
      send("sam");
      await().atMost(TIMEOUT).until(() -> !operations.list(topic, topic, false, null, 1).isEmpty());
    }
    int position = sent.size();
    stopPostgres();
    try {
      send(takeover ? "priya" : "sam");
      send("priya");
      awaitFallback(output, position);
      assertThat(app.runs).hasSize(position);
    } finally {
      startPostgres();
    }
    awaitSuccess(position + 1);
    if (!takeover) assertThat(app.runs).extracting(run -> run.event().number()).doesNotContain(1L);
    drainAndCheckOrder();
  }

  /** G1 and G3. */
  @Test
  void sixthHoldWaitsForAWorkerButHealthyEventsAtTheLimitRun(CapturedOutput output)
      throws Exception {
    for (int n = 0; n < 5; n++) send("sam");
    send("priya");
    awaitSuccess(5);
    send("lee");
    send("priya");
    awaitFallback(output, 6);
    await()
        .atMost(TIMEOUT)
        .until(() -> app.runs.stream().filter(run -> run.event().number() == 6).count() >= 2);
    assertThat(app.runs).extracting(run -> run.event().number()).doesNotContain(7L);
    var offers = app.runs.stream().filter(run -> run.event().number() == 6).toList();
    assertThat(Duration.between(offers.getFirst().start(), offers.get(1).start()))
        .isGreaterThanOrEqualTo(Duration.ofSeconds(1));
    var sam = operations.list(topic, topic, false, null, 1).getFirst();
    assertThat(sam.heldEvents()).isEqualTo(5);
    app.samFails = false;
    operations.retry(sam.id());
    awaitSuccess(7);
    assertThat(operations.list(topic, topic, false, null, 5))
        .anySatisfy(hold -> {
          assertThat(hold.oldestPosition()).isEqualTo(6);
          assertThat(hold.attempts()).isOne();
        });
    drainAndCheckOrder();
  }

  /** G1 and G2. The server cancels a blocked statement before the driver gives up. */
  @Test
  void retriesAfterTheFiveSecondStatementTimeout(CapturedOutput output) throws Exception {
    send("priya");
    awaitSuccess(0);
    try (var other = context.getBean(DataSource.class).getConnection();
        var lock = other.createStatement()) {
      other.setAutoCommit(false);
      lock.execute("lock orka.partition_claim in access exclusive mode");
      long start = System.nanoTime();
      send("sam");
      send("priya");
      awaitFallback(output, 1);
      assertThat(Duration.ofNanos(System.nanoTime() - start))
          .isGreaterThanOrEqualTo(Duration.ofMillis(4900));
      assertThat(app.runs).hasSize(2);
      other.rollback();
    }
    awaitSuccess(2);
    drainAndCheckOrder();
  }

  /**
   * G1 and G2. Freeze PostgreSQL while the hold is committing, after it has locked the partition.
   */
  @Test
  void givesUpOnASilentCommitAndChecksTheHoldBeforeGoingOn(CapturedOutput output) throws Exception {
    send("priya");
    awaitSuccess(0);
    var database = context.getBean(DataSource.class);
    var sql = new JdbcTemplate(database);
    sql.execute(
        """
        create function wait_at_commit() returns trigger language plpgsql as $$
        begin
          perform pg_advisory_xact_lock(96);
          return new;
        end $$;
        create constraint trigger wait_at_commit after insert on orka.held_event
          deferrable initially deferred for each row execute function wait_at_commit()
        """);
    try (var other = database.getConnection();
        var lock = other.createStatement()) {
      other.setAutoCommit(false);
      lock.execute("select pg_advisory_xact_lock(96)");
      send("sam");
      send("sam");
      send("priya");
      await()
          .atMost(TIMEOUT)
          .until(() ->
              sql.queryForObject(
                  "select exists(select from pg_locks where locktype='advisory' and not granted and objid=96)",
                  Boolean.class));
      var docker = POSTGRES.getDockerClient();
      var id = POSTGRES.getContainerId();
      docker.pauseContainerCmd(id).exec();
      try {
        await()
            .atMost(Duration.ofSeconds(9))
            .until(() ->
                output
                    .getAll()
                    .contains("ORKA could not finish the event at position 1 of " + topic));
        assertThat(app.runs).hasSize(2);
      } finally {
        docker.unpauseContainerCmd(id).exec();
      }
      other.rollback();
    } finally {
      sql.execute("drop trigger wait_at_commit on orka.held_event; drop function wait_at_commit()");
    }
    awaitSuccess(3);
    assertThat(operations.list(topic, topic, false, null, 1).getFirst().heldEvents()).isEqualTo(2);
    drainAndCheckOrder();
  }

  private void send(String key) throws Exception {
    sent.add(new Event(key, sent.size()));
    producer.send(new ProducerRecord<>(topic, key, "payment")).get();
  }

  private void awaitSuccess(long position) {
    await()
        .atMost(TIMEOUT)
        .until(() ->
            app.runs.stream().anyMatch(run -> run.succeeded() && run.event().number() == position));
  }

  private void awaitFallback(CapturedOutput output, int position) {
    await()
        .atMost(TIMEOUT)
        .until(() ->
            output
                .getAll()
                .contains(
                    "ORKA could not finish the event at position " + position + " of " + topic));
  }

  private void drainAndCheckOrder() {
    app.samFails = false;
    app.leeFails = false;
    operations.retryAll(topic, topic);
    await().atMost(TIMEOUT).until(() -> operations.list(topic, topic, false, null, 1).isEmpty());
    assertThat(OrderChecker.check(sent, app.runs, Map.of(), Set.of()).violations()).isEmpty();
  }

  private static void stopPostgres() {
    POSTGRES.getDockerClient().stopContainerCmd(POSTGRES.getContainerId()).exec();
  }

  private static void startPostgres() {
    POSTGRES.getDockerClient().startContainerCmd(POSTGRES.getContainerId()).exec();
  }

  @SpringBootConfiguration
  @EnableAutoConfiguration
  static class App {
    final List<Run> runs = new CopyOnWriteArrayList<>();
    final AtomicInteger assignments = new AtomicInteger();
    final AtomicInteger revocations = new AtomicInteger();
    volatile boolean samFails = true;
    volatile boolean leeFails = true;

    @Bean
    ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>>
        countRebalances() {
      return container ->
          container
              .getContainerProperties()
              .setConsumerRebalanceListener(
                  new ConsumerRebalanceListener() {
                    @Override
                    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                      if (!partitions.isEmpty()) assignments.incrementAndGet();
                    }

                    @Override
                    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                      if (!partitions.isEmpty()) revocations.incrementAndGet();
                    }
                  });
    }

    @OrderedRetry(maxAttempts = "1", maxHeldPerPartition = "5", workers = "1")
    @KafkaListener(id = "payments", groupId = "${topic}", topics = "${topic}")
    void handle(ConsumerRecord<String, String> record) {
      var start = Instant.now();
      boolean fail =
          ("sam".equals(record.key()) && samFails) || ("lee".equals(record.key()) && leeFails);
      runs.add(
          new Run(new Event(record.key(), record.offset()), start, Instant.now(), !fail, false));
      if (fail) throw new IllegalStateException();
    }
  }
}
