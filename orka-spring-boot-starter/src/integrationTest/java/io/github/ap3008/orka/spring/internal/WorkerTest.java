package io.github.ap3008.orka.spring.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.ap3008.orka.core.testing.OrderChecker;
import io.github.ap3008.orka.core.testing.OrderChecker.Event;
import io.github.ap3008.orka.core.testing.OrderChecker.Report;
import io.github.ap3008.orka.core.testing.TestVersions;
import io.github.ap3008.orka.spring.OrderedRetry;
import io.github.ap3008.orka.spring.internal.RawBytesTest.Payment;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringSerializer;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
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
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.messaging.handler.annotation.Headers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Held events are retried in a running app, on real Kafka and PostgreSQL. */
@Timeout(180)
@ExtendWith(OutputCaptureExtension.class)
class WorkerTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(60);
  private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");
  private static final PostgreSQLContainer POSTGRES = TestVersions.postgres();

  private static KafkaProducer<String, String> producer;

  /** Also the name of the consumer group. */
  private String topic;

  /** Ends every handler call that a test left waiting. */
  private final CountDownLatch release = new CountDownLatch(1);

  @BeforeAll
  static void startContainers() {
    Startables.deepStart(KAFKA, POSTGRES).join();
    producer = new KafkaProducer<>(kafka(), new StringSerializer(), new StringSerializer());
  }

  @AfterAll
  static void stopContainers() {
    producer.close();
    KAFKA.stop();
    POSTGRES.stop();
  }

  @BeforeEach
  void nameTopic() {
    topic = "t" + UUID.randomUUID();
  }

  @AfterEach
  void releaseHandlers() {
    release.countDown();
  }

  /** G1, G2 and G5. */
  @ParameterizedTest
  @ValueSource(strings = {"RECORD", "BATCH"})
  void retriesInOrderAndThenLiftsTheHold(String ackMode) throws Exception {
    createTopic(topic, Map.of());
    try (var app = start("spring.kafka.listener.ack-mode=" + ackMode)) {
      var failures = new AtomicInteger();
      handler(
          app,
          record -> {
            if (record.offset() == 0 && failures.incrementAndGet() <= 3) {
              throw new IllegalStateException("boom");
            }
          });
      send("sam", "deposit");
      send("sam", "withdrawal");
      send("priya", "deposit");
      send("sam", "transfer");
      await().atMost(TIMEOUT).until(() -> succeeded(app) == 4 && holds() == 0);

      send("sam", "refund");
      await().atMost(TIMEOUT).until(() -> succeeded(app) == 5);

      assertThat(report(app, Set.of()).violations()).isEmpty();
      assertThat(runs(app)).filteredOn(run -> run.event().number() == 0).hasSize(4);
      assertThat(runs(app).stream().filter(Run::onWorker).map(run -> run.event().number()))
          .containsExactly(0L, 0L, 0L, 1L, 3L);
    }
  }

  /** G3, the main test. */
  @Test
  void otherCustomersNeverWaitForTheOneWhoFails() throws Exception {
    createTopic(topic, Map.of());
    try (var app = start();
        var clock = Executors.newSingleThreadScheduledExecutor()) {
      handler(
          app,
          record -> {
            if (record.key().equals("sam")) {
              throw new IllegalStateException("boom");
            }
          });
      send("sam", "deposit");
      await().atMost(TIMEOUT).until(() -> holds() == 1);

      var sentAt = new ConcurrentHashMap<String, Instant>();
      var sending = new ArrayList<Future<?>>();
      for (int i = 0; i < 200; i++) {
        int number = i;
        Callable<Void> next =
            () -> {
              if (number % 10 == 0) {
                send("sam", "withdrawal");
              }
              sentAt.put("" + number, Instant.now());
              send("customer " + number % 20, "" + number);
              return null;
            };
        sending.add(clock.schedule(next, 100L * number, TimeUnit.MILLISECONDS));
      }
      for (var sent : sending) {
        sent.get();
      }
      await().atMost(TIMEOUT).until(() -> succeeded(app) == 200 && held().size() == 21);

      var others = runs(app).stream().filter(run -> !run.event().key().equals("sam")).toList();
      assertThat(others)
          .hasSize(200)
          .allSatisfy(run ->
              assertThat(Duration.between(sentAt.get(run.value()), run.finish()))
                  .isLessThan(Duration.ofSeconds(2)));
      assertThat(runs(app)).filteredOn(Run::onWorker).hasSizeGreaterThanOrEqualTo(3);
      assertThat(report(app, Set.copyOf(held())).violations()).isEmpty();
    }
  }

  /** ADR 0001. Every field and header is compared. */
  @ParameterizedTest
  @CsvSource({
    "RECORD, false, CreateTime",
    "BATCH, false, CreateTime",
    "RECORD, true, CreateTime",
    "RECORD, false, LogAppendTime"
  })
  void theHandlerSeesTheSameEventAgain(String ackMode, boolean instances, String timestampType)
      throws Exception {
    createTopic(topic, Map.of("message.timestamp.type", timestampType));
    var type = header("__TypeId__", Payment.class.getName());
    var trace = header("trace", "abc");
    var settings =
        Stream.of(
                "spring.kafka.listener.ack-mode=" + ackMode,
                "delivery-attempt=true",
                "spring.kafka.consumer.value-deserializer="
                    + JacksonJsonDeserializer.class.getName(),
                "spring.kafka.consumer.properties[spring.json.trusted.packages]=*")
            .collect(Collectors.toCollection(ArrayList::new));
    if (instances) {
      settings.add("instances=true");
    }
    try (var app = start(settings.toArray(String[]::new))) {
      handler(
          app,
          record -> {
            if (!onWorker()) {
              throw new IllegalStateException("boom");
            }
          });
      producer.send(event("sam", "{\"amount\":1}", trace, type, trace)).get();
      producer.send(event("priya", null, trace)).get();
      producer.send(event(null, null)).get();
      await().atMost(TIMEOUT).until(() -> succeeded(app) == 3);

      for (long position = 0; position < 3; position++) {
        long number = position;
        var both = seen(app).stream().filter(seen -> seen.record().offset() == number).toList();
        assertThat(both).hasSize(2);
        var first = both.get(0);
        var retry = both.get(1);

        assertThat(first.group()).isEqualTo(topic);
        assertThat(first.headers())
            .contains(header(KafkaHeaders.LISTENER_INFO, "about this listener"))
            .extracting(Header::key)
            .contains(KafkaHeaders.DELIVERY_ATTEMPT);
        assertThat(retry.record())
            .usingRecursiveComparison()
            .ignoringFields("headers")
            .isEqualTo(first.record());
        assertThat(retry.headers()).isEqualTo(first.headers());
        assertThat(retry.springsHeaders())
            .usingRecursiveComparison()
            .isEqualTo(first.springsHeaders());

        assertThat(first.record().timestampType().toString()).isEqualTo(timestampType);
        assertThat(first.springsHeaders()).containsKey(KafkaHeaders.TIMESTAMP_TYPE);
        assertThat(first.record().leaderEpoch()).isPresent();
      }
      assertThat(seen(app).getFirst().record().value()).isEqualTo(new Payment(1));
    }
  }

  /** G2: the event that already runs is finished, and the next one of its key waits. */
  @ParameterizedTest
  @ValueSource(strings = {"the listener is paused", "the listener stops", "the app stops"})
  void retriesNothingWhile(String how) throws Exception {
    createTopic(topic, Map.of());
    try (var app = start()) {
      var listener = listener(app);
      var retrying = new CountDownLatch(1);
      handler(
          app,
          record -> {
            if (!onWorker()) {
              throw new IllegalStateException("boom");
            }
            retrying.countDown();
            release.await();
          });
      send("sam", "deposit");
      send("sam", "withdrawal");
      await().atMost(TIMEOUT).until(() -> held().size() == 2);
      assertThat(retrying.await(60, TimeUnit.SECONDS)).isTrue();

      Runnable stop =
          switch (how) {
            case "the listener is paused" -> listener::pause;
            case "the listener stops" -> listener::stop;
            default -> app::stop;
          };
      var stopping = CompletableFuture.runAsync(stop);
      await().atMost(TIMEOUT).until(() -> listener.isPauseRequested() || !listener.isRunning());
      release.countDown();
      stopping.get();
      await().atMost(TIMEOUT).until(() -> held().size() == 1);
      await().during(Duration.ofSeconds(3)).atMost(TIMEOUT).until(() -> succeeded(app) == 1);

      switch (how) {
        case "the listener is paused" -> listener.resume();
        case "the listener stops" -> listener.start();
        default -> app.start();
      }
      await().atMost(TIMEOUT).until(() -> succeeded(app) == 2 && holds() == 0);
      assertThat(report(app, Set.of()).violations()).isEmpty();
    }
  }

  /** G1 and G5. */
  @Test
  void stoppingTheAppLetsARetryFinish() throws Exception {
    createTopic(topic, Map.of());
    List<Run> runs;
    try (var app = start()) {
      runs = runs(app);
      var retrying = new CountDownLatch(1);
      handler(
          app,
          record -> {
            if (!onWorker()) {
              throw new IllegalStateException("boom");
            }
            retrying.countDown();
            release.await();
          });
      send("sam", "deposit");
      assertThat(retrying.await(60, TimeUnit.SECONDS)).isTrue();
      CompletableFuture.delayedExecutor(3, TimeUnit.SECONDS).execute(release::countDown);
    }

    assertThat(runs).extracting(Run::succeeded).containsExactly(false, true);
    assertThat(holds()).isZero();
  }

  /** G1. A handler that ignores the interrupt keeps its key until the lease expires. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void stopsWithin10SecondsWhenAHandlerNeverReturns(boolean endsWhenInterrupted) throws Exception {
    createTopic(topic, Map.of());
    var retrying = new CountDownLatch(1);
    var app = start();
    handler(
        app,
        record -> {
          if (!onWorker()) {
            throw new IllegalStateException("boom");
          }
          retrying.countDown();
          while (release.getCount() > 0) {
            try {
              release.await();
            } catch (InterruptedException e) {
              if (endsWhenInterrupted) {
                throw e;
              }
            }
          }
        });
    send("sam", "deposit");
    assertThat(retrying.await(60, TimeUnit.SECONDS)).isTrue();

    long start = System.nanoTime();
    app.close();
    assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(10));
    assertThat(query("select attempts from orka.held_event where topic = ?")).containsExactly("1");
    assertThat(query("select lease_until > now() from orka.held_key where topic = ?"))
        .containsExactly(endsWhenInterrupted ? "f" : "t");

    try (var restarted = start()) {
      await().atMost(TIMEOUT).until(() -> succeeded(restarted) == 1 && holds() == 0);
      assertThat(runs(restarted)).hasSize(1).allMatch(Run::onWorker);
    }
  }

  /** The number doesn't depend on the topics or on the consumer threads. */
  @Test
  void fourWorkersServeAllTopicsOfAListener() throws Exception {
    var other = topic + "-other";
    createTopic(topic, Map.of());
    createTopic(other, Map.of());
    try (var app = start("topics=" + topic + "," + other, "spring.kafka.listener.concurrency=2")) {
      var running = new AtomicInteger();
      handler(
          app,
          record -> {
            if (!onWorker()) {
              throw new IllegalStateException("boom");
            }
            running.incrementAndGet();
            release.await();
          });
      for (int i = 0; i < 3; i++) {
        send("customer " + i, "deposit");
        producer.send(new ProducerRecord<>(other, "customer " + i, "deposit")).get();
      }
      await().atMost(TIMEOUT).until(() -> running.get() == 4);
      var workers =
          Thread.getAllStackTraces().keySet().stream()
              .map(Thread::getName)
              .filter(name -> name.startsWith("orka-payments-worker-"));
      assertThat(workers)
          .containsExactlyInAnyOrder(
              "orka-payments-worker-1",
              "orka-payments-worker-2",
              "orka-payments-worker-3",
              "orka-payments-worker-4");

      release.countDown();
      await().atMost(TIMEOUT).until(() -> succeeded(app) == 6);
    }
  }

  /** G1 and G5: a success that can't be stored yet is neither lost nor repeated. */
  @Test
  void survivesAnOutageOfTheDatabaseAndLogsItOnce(CapturedOutput output) throws Exception {
    createTopic(topic, Map.of());
    try (var app = start()) {
      var database = app.getBean(HoldTest.WatchedDatabase.class);
      handler(
          app,
          record -> {
            if (!onWorker()) {
              throw new IllegalStateException("boom");
            }
            database.down = true;
          });
      send("sam", "secret deposit");
      await().atMost(TIMEOUT).until(() -> output.getOut().contains("can't look for held events"));
      await().atMost(TIMEOUT).until(() -> database.workerRefusals.get() >= 12);
      database.down = false;
      await().atMost(TIMEOUT).until(() -> holds() == 0);
      await().atMost(TIMEOUT).until(() -> output.getOut().contains("can look for held events"));

      assertThat(runs(app)).extracting(Run::succeeded).containsExactly(false, true);
    }
    assertThat(output)
        .contains("can't record that the event at position 0 of ")
        .doesNotContain("customer data of", "secret deposit", "boom");
    assertThat(output.getOut().split("ORKA can't look for held events", -1)).hasSize(2);
  }

  /**
   * G3: a worker that waits for a connection holds up nobody else. If the listener is paused in the
   * meantime, the worker claims nothing.
   */
  @Test
  void healthyEventsRunWhileTheConnectionPoolIsEmpty() throws Exception {
    createTopic(topic, Map.of());
    try (var app = start("spring.datasource.hikari.maximum-pool-size=2")) {
      handler(
          app,
          record -> {
            if (record.key().equals("sam")) {
              throw new IllegalStateException("boom");
            }
          });
      send("sam", "deposit");
      await().atMost(TIMEOUT).until(() -> holds() == 1);
      var pool = app.getBean(DataSource.class);
      try (var one = pool.getConnection();
          var two = pool.getConnection()) {
        assertThat(one).isNotSameAs(two);
        await().atMost(TIMEOUT).until(WorkerTest::aWorkerWaitsForAConnection);
        send("priya", "deposit");
        await().atMost(Duration.ofSeconds(2)).until(() -> succeeded(app) == 1);
        await()
            .atMost(TIMEOUT)
            .until(() ->
                query("select next_attempt_at <= now() from orka.held_key where topic = ?")
                    .equals(List.of("t")));
        listener(app).pause();
      }
      int runs = runs(app).size();
      await().during(Duration.ofSeconds(3)).atMost(TIMEOUT).until(() -> runs(app).size() == runs);
    }
  }

  /** G1, G2 and G5: a seek during a poll takes effect on the next poll. */
  @ParameterizedTest
  @ValueSource(strings = {"RECORD", "BATCH"})
  void replaysInOrderWhenTheAppSeeksBackWithoutARebalance(String ackMode) throws Exception {
    createTopic(topic, Map.of());
    send("priya", "deposit");
    send("sam", "deposit");
    send("sam", "transfer");
    send("priya", "deposit");
    send("priya", "transfer");
    try (var app =
        start(
            "interceptor=true",
            "spring.kafka.listener.auto-startup=false",
            "spring.kafka.listener.ack-mode=" + ackMode,
            "first-delay=60s")) {
      handler(
          app,
          record -> {
            if (record.offset() == 2 || (record.offset() == 1 && !onWorker())) {
              throw new IllegalStateException("boom");
            }
          });
      var partition = new TopicPartition(topic, 0);
      var progress = new CompletableFuture<Long>();
      var seek = new CompletableFuture<Void>();
      app.getBean(App.class).intercept =
          (record, consumer) -> {
            if (record.offset() == 3 && !progress.isDone()) {
              seek.orTimeout(60, TimeUnit.SECONDS).join();
              consumer.seek(partition, 0);
            }
            if (record.offset() == 1 && seek.isDone()) {
              progress.complete(consumer.committed(Set.of(partition)).get(partition).offset());
            }
            return record;
          };
      listener(app).start();
      await().atMost(TIMEOUT).until(() -> held().size() == 2);
      nextAttempt("0 seconds");
      await()
          .atMost(TIMEOUT)
          .until(() ->
              query("select attempts from orka.held_event where topic = ? and record_offset = 2")
                  .equals(List.of("1")));
      nextAttempt("1 hour");
      handler(app, record -> {});
      assertThat(order(app)).containsExactly("0 consumer", "1 consumer", "1 worker", "2 worker");
      runs(app).clear();
      seek.complete(null);
      await().atMost(TIMEOUT).until(() -> runs(app).size() >= 5);
      nextAttempt("0 seconds");
      await().atMost(TIMEOUT).until(() -> holds() == 0);

      assertThat(order(app))
          .containsExactly(
              "3 consumer",
              "4 consumer",
              "0 consumer",
              "3 consumer",
              "4 consumer",
              "1 worker",
              "2 worker");
      assertThat(progress.get(60, TimeUnit.SECONDS)).isEqualTo(ackMode.equals("BATCH") ? 0L : 1L);
    }
  }

  /** G2 and G5: a held event waits for the older ones of its key. */
  @Test
  void runsEventsAgainInOrderWhenProgressIsMovedBack() throws Exception {
    holdSamsLastEventAndMoveProgressBack();
    nextAttempt("1 hour");

    try (var app = start()) {
      await().atMost(TIMEOUT).until(() -> held().size() == 3 && !isReplaying());
      nextAttempt("0 seconds");
      await().atMost(TIMEOUT).until(() -> succeeded(app) == 4 && holds() == 0);

      assertThat(order(app)).containsExactly("1 consumer", "0 worker", "2 worker", "3 worker");
    }
  }

  /** G5: the workers start before the first event arrives, so before the replay is noticed. */
  @Test
  void runsADueEventAgainInItsPlaceIfItRanBeforeTheReplayWasNoticed() throws Exception {
    holdSamsLastEventAndMoveProgressBack();
    nextAttempt("0 seconds");

    try (var noTakeover = database().getConnection();
        var lock =
            noTakeover.prepareStatement(
                "select from orka.partition_claim where topic = ? for update")) {
      noTakeover.setAutoCommit(false);
      lock.setString(1, topic);
      lock.execute();
      try (var app = start()) {
        await().atMost(TIMEOUT).until(() -> succeeded(app) == 1 && holds() == 0);
        noTakeover.rollback();
        await().atMost(TIMEOUT).until(() -> succeeded(app) == 5 && !isReplaying());

        assertThat(order(app))
            .containsExactly("3 worker", "0 consumer", "1 consumer", "2 consumer", "3 consumer");
      }
    }
  }

  /** Sam's events are 0, 2 and 3. Event 1 is another customer's, and was held and handled. */
  private void holdSamsLastEventAndMoveProgressBack() throws Exception {
    createTopic(topic, Map.of());
    try (var app = start()) {
      handler(
          app,
          record -> {
            if (record.offset() == 3 || (record.offset() == 1 && !onWorker())) {
              throw new IllegalStateException("boom");
            }
          });
      send("sam", "deposit");
      send("lee", "deposit");
      send("sam", "withdrawal");
      send("sam", "transfer");
      await().atMost(TIMEOUT).until(() -> succeeded(app) == 3 && held().size() == 1);
    }
    try (var admin = Admin.create(kafka())) {
      var start = Map.of(new TopicPartition(topic, 0), new OffsetAndMetadata(0));
      admin.alterConsumerGroupOffsets(topic, start).all().get();
    }
  }

  private void nextAttempt(String fromNow) {
    new JdbcTemplate(database())
        .update(
            "update orka.held_key set next_attempt_at = now() + ?::interval where topic = ?",
            fromNow,
            topic);
  }

  private boolean isReplaying() {
    return query("select replay_until is not null from orka.partition_claim where topic = ?")
        .equals(List.of("t"));
  }

  private static List<String> order(ConfigurableApplicationContext app) {
    return runs(app).stream()
        .map(run -> run.event().number() + (run.onWorker() ? " worker" : " consumer"))
        .toList();
  }

  private static boolean aWorkerWaitsForAConnection() {
    return Thread.getAllStackTraces().entrySet().stream()
        .filter(thread -> thread.getKey().getName().startsWith("orka-payments-worker-"))
        .flatMap(thread -> Stream.of(thread.getValue()))
        .anyMatch(frame -> frame.getClassName().endsWith("ConcurrentBag"));
  }

  @Test
  void warnsThatARecordInterceptorDoesNotRunOnRetries(CapturedOutput output) throws Exception {
    createTopic(topic, Map.of());
    try (var app = start("interceptor=true")) {
      handler(
          app,
          record -> {
            if (!onWorker()) {
              throw new IllegalStateException("boom");
            }
          });
      send("sam", "deposit");
      await().atMost(TIMEOUT).until(() -> succeeded(app) == 1);

      assertThat(app.getBean(App.class).intercepted).hasValue(1);
    }
    assertThat(output).containsOnlyOnce("doesn't run when ORKA retries a held event");
  }

  private static boolean onWorker() {
    return Thread.currentThread().getName().startsWith("orka-");
  }

  private static void handler(ConfigurableApplicationContext app, Handler handler) {
    app.getBean(App.class).handler = handler;
  }

  private static List<Run> runs(ConfigurableApplicationContext app) {
    return app.getBean(App.class).runs;
  }

  private static List<Seen> seen(ConfigurableApplicationContext app) {
    return app.getBean(App.class).seen;
  }

  private static long succeeded(ConfigurableApplicationContext app) {
    return app.getBean(App.class).runs.stream().filter(Run::succeeded).count();
  }

  private static MessageListenerContainer listener(ConfigurableApplicationContext app) {
    return app.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer("payments");
  }

  /** Every event of these tests runs at least once, or is held. */
  private static Report report(ConfigurableApplicationContext app, Set<Event> held) {
    var arrivals =
        Stream.concat(runs(app).stream().map(Run::event), held.stream())
            .distinct()
            .sorted((a, b) -> Long.compare(a.number(), b.number()))
            .toList();
    var history =
        runs(app).stream()
            .map(run ->
                new OrderChecker.Run(
                    run.event(), run.start(), run.finish(), run.succeeded(), false))
            .toList();
    return OrderChecker.check(arrivals, history, Map.of(), held);
  }

  private List<Event> held() {
    return new JdbcTemplate(database())
        .query(
            "select convert_from(record_key, 'UTF8'), record_offset from orka.held_event"
                + " where topic = ? and state = 'HELD' order by record_offset",
            (row, number) -> new Event(row.getString(1), row.getLong(2)),
            topic);
  }

  private int holds() {
    return query("select partition from orka.held_key where topic = ?").size();
  }

  private List<String> query(String sql) {
    return new JdbcTemplate(database()).queryForList(sql, String.class, topic);
  }

  private static DataSource database() {
    return new DriverManagerDataSource(
        POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
  }

  private void send(String key, String value) throws Exception {
    producer.send(event(key, value)).get();
  }

  private ProducerRecord<String, String> event(
      @Nullable String key, @Nullable String value, Header... headers) {
    return new ProducerRecord<>(topic, null, key, value, List.of(headers));
  }

  private static Header header(String name, String value) {
    return new RecordHeader(name, value.getBytes(UTF_8));
  }

  private static void createTopic(String name, Map<String, String> settings) throws Exception {
    try (var admin = Admin.create(kafka())) {
      admin.createTopics(List.of(new NewTopic(name, 1, (short) 1).configs(settings))).all().get();
    }
  }

  private static Map<String, Object> kafka() {
    return Map.of("bootstrap.servers", KAFKA.getBootstrapServers());
  }

  private ConfigurableApplicationContext start(String... settings) {
    var common =
        Stream.of(
            "group=" + topic,
            "topics=" + topic,
            "spring.datasource.url=" + POSTGRES.getJdbcUrl(),
            "spring.datasource.username=" + POSTGRES.getUsername(),
            "spring.datasource.password=" + POSTGRES.getPassword(),
            "spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
            "spring.kafka.consumer.auto-offset-reset=earliest");
    var properties =
        Stream.concat(common, Stream.of(settings))
            .map(setting -> setting.split("=", 2))
            .collect(
                Collectors.toMap(
                    setting -> setting[0], setting -> (Object) setting[1], (a, b) -> b));
    return new SpringApplicationBuilder(App.class).properties(properties).run();
  }

  @FunctionalInterface
  interface Handler {
    void handle(ConsumerRecord<String, Object> record) throws Exception;
  }

  /** The number of an event is its position. */
  record Run(
      Event event, String value, Instant start, Instant finish, boolean succeeded, String thread) {

    boolean onWorker() {
      return thread.startsWith("orka-");
    }
  }

  /** What the handler was given. The headers are copied, as the record's own can change. */
  record Seen(
      ConsumerRecord<String, Object> record,
      List<Header> headers,
      Map<String, Object> springsHeaders) {

    Object group() {
      return springsHeaders.get(KafkaHeaders.GROUP_ID);
    }
  }

  @SpringBootConfiguration
  @EnableAutoConfiguration
  static class App {

    final List<Run> runs = new CopyOnWriteArrayList<>();
    final List<Seen> seen = new CopyOnWriteArrayList<>();
    final AtomicInteger intercepted = new AtomicInteger();
    volatile RecordInterceptor<Object, Object> intercept = (record, consumer) -> record;
    volatile Handler handler = record -> {};

    @Bean
    static BeanPostProcessor watchDatabase() {
      return HoldTest.App.watchDatabase();
    }

    @Bean
    ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>>
        ownSettings(@Value("${delivery-attempt:false}") boolean deliveryAttempt) {
      return container ->
          container.getContainerProperties().setDeliveryAttemptHeader(deliveryAttempt);
    }

    @Bean
    @ConditionalOnProperty("instances")
    DefaultKafkaConsumerFactory<Object, Object> consumerFactory(KafkaProperties properties) {
      var json = new JacksonJsonDeserializer<>(Object.class);
      json.addTrustedPackages("*");
      var configs = KafkaConfigBuilder.of(properties).consumer().build();
      var factory = new DefaultKafkaConsumerFactory<Object, Object>(configs);
      factory.setValueDeserializer(json);
      factory.setConfigureDeserializers(false);
      return factory;
    }

    @Bean
    @ConditionalOnProperty("interceptor")
    RecordInterceptor<Object, Object> interceptor() {
      return (record, consumer) -> {
        intercepted.incrementAndGet();
        return intercept.intercept(record, consumer);
      };
    }

    @OrderedRetry(initialDelay = "${first-delay:1s}")
    @KafkaListener(
        id = "payments",
        groupId = "${group}",
        topics = "#{'${topics}'.split(',')}",
        info = "about this listener")
    void handle(ConsumerRecord<String, Object> record, @Headers Map<String, Object> headers)
        throws Exception {
      seen.add(new Seen(record, List.of(record.headers().toArray()), new HashMap<>(headers)));
      var key = Optional.ofNullable(record.key()).orElse("none");
      var event = new Event(key, record.offset());
      var start = Instant.now();
      boolean succeeded = false;
      try {
        handler.handle(record);
        succeeded = true;
      } finally {
        var thread = Thread.currentThread().getName();
        runs.add(new Run(event, "" + record.value(), start, Instant.now(), succeeded, thread));
      }
    }
  }
}
