package io.github.ap3008.orka.spring.internal;

import static java.util.stream.Collectors.toSet;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.ap3008.orka.core.testing.OrderChecker;
import io.github.ap3008.orka.core.testing.OrderChecker.Event;
import io.github.ap3008.orka.core.testing.TestVersions;
import io.github.ap3008.orka.spring.OrderedRetry;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.CommitFailedException;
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
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Kafka moves partitions between two instances of an app while customers are on hold.
 *
 * <p>The topic has two partitions. The first instance starts alone and owns both, so when the
 * second one joins, exactly one moves. Kafka chooses which, with either group protocol. So a
 * customer fails on each partition, and a test picks its Sam once it sees who owns what.
 *
 * <p>No retry is due by itself: a test makes it due with {@link #retryNow}.
 */
@Timeout(180)
@ExtendWith(OutputCaptureExtension.class)
class RebalanceTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(60);
  private static final KafkaContainer KAFKA =
      new KafkaContainer("apache/kafka:4.4.0")
          .withEnv("KAFKA_GROUP_CONSUMER_MIN_HEARTBEAT_INTERVAL_MS", "500")
          .withEnv("KAFKA_GROUP_CONSUMER_HEARTBEAT_INTERVAL_MS", "500");
  private static final PostgreSQLContainer POSTGRES = TestVersions.postgres();

  private static KafkaProducer<String, String> producer;

  /** Also the name of the consumer group. */
  private String topic;

  private final List<Event> arrivals = new CopyOnWriteArrayList<>();

  /** The runs of all instances, in the order in which they finished. */
  private final List<Run> runs = new CopyOnWriteArrayList<>();

  private final List<ConfigurableApplicationContext> contexts = new CopyOnWriteArrayList<>();

  /** Ends every handler call that a test left waiting. */
  private final CountDownLatch release = new CountDownLatch(1);

  private volatile Handler handler =
      (instance, record) -> {
        if (record.value().startsWith("fail") && !onWorker()) {
          throw new IllegalStateException("boom");
        }
      };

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
  void createTopic() throws Exception {
    topic = "t" + UUID.randomUUID();
    try (var admin = Admin.create(kafka())) {
      admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1))).all().get();
    }
  }

  @AfterEach
  void closeInstances() {
    release.countDown();
    contexts.forEach(ConfigurableApplicationContext::close);
  }

  /** G1 and G2. */
  @ParameterizedTest
  @ValueSource(strings = {"classic", "consumer"})
  void theNewOwnerKeepsHoldingInOrder(String protocol) throws Exception {
    var first = start("first", protocol);
    failOnBothPartitions();
    var second = start("second", protocol);
    awaitOnePartitionEach(first, second);
    int moved = onlyPartition(second);
    var sam = "sam " + moved;

    send(moved, sam, "withdrawal");
    send(moved, sam, "transfer");
    send(moved, "priya", "deposit");
    await().atMost(TIMEOUT).until(() -> runsOf("priya").size() == 1);
    assertThat(runsOf("priya")).containsExactly("second consumer");
    assertThat(runsOf(sam)).containsExactly("first consumer");
    assertThat(held(sam)).isEqualTo(3);

    retryNow();
    awaitAllHandled();
    send(moved, sam, "refund");
    awaitAllHandled();

    assertThat(runsOf(sam)).hasSize(5).endsWith("second consumer");
    assertThat(runsOf(sam).subList(1, 4)).allMatch(run -> run.endsWith("worker"));
    assertNothingLostOrOutOfOrder(Set.of());
  }

  /**
   * G1, G2 and G5: the retry's result is recorded, although another instance is the owner now. The
   * other instance's workers don't wait for that.
   */
  @ParameterizedTest
  @ValueSource(strings = {"classic", "consumer"})
  void anInstanceLeavesDuringARetry(String protocol) throws Exception {
    var retrying = new CountDownLatch(2);
    var failing = handler;
    handler =
        (instance, record) -> {
          failing.handle(instance, record);
          if (instance.equals("first")) {
            retrying.countDown();
            release.await();
          }
        };
    var first = start("first", protocol);
    failOnBothPartitions();
    retryNow();
    retrying.await();
    var second = start("second", protocol);
    awaitOnePartitionEach(first, second);
    int kept = onlyPartition(first);
    var sam = "sam " + kept;
    send(onlyPartition(second), "lee", "fail deposit");
    await().atMost(TIMEOUT).until(() -> held("lee") == 1);

    var leaving = CompletableFuture.runAsync(first.context()::close);
    await().atMost(TIMEOUT).until(() -> second.assigned().size() == 2);
    send(kept, sam, "withdrawal");
    retryNow();
    await().atMost(TIMEOUT).until(() -> held(sam) == 2 && held("lee") == 0);
    assertThat(runsOf("lee")).containsExactly("second consumer", "second worker");
    assertThat(runsOf(sam)).containsExactly("first consumer");
    assertThat(leaving).isNotDone();

    release.countDown();
    leaving.get();
    awaitAllHandled();
    assertThat(runsOf(sam)).containsExactly("first consumer", "first worker", "second worker");
    assertNothingLostOrOutOfOrder(Set.of());
  }

  /** G2: while the partition was away, Sam's hold ended and Lee's began. */
  @ParameterizedTest
  @ValueSource(strings = {"classic", "consumer"})
  void anInstanceLoadsTheHoldsAgainWhenAPartitionComesBack(String protocol) throws Exception {
    var first = start("first", protocol);
    failOnBothPartitions();
    var second = start("second", protocol);
    awaitOnePartitionEach(first, second);
    int moved = onlyPartition(second);
    var sam = "sam " + moved;

    retryNow();
    await().atMost(TIMEOUT).until(() -> holds() == 0);
    send(moved, "lee", "fail deposit");
    await().atMost(TIMEOUT).until(() -> held("lee") == 1);
    second.context().close();
    await().atMost(TIMEOUT).until(() -> first.assigned().size() == 2);

    send(moved, "lee", "withdrawal");
    send(moved, sam, "withdrawal");
    await().atMost(TIMEOUT).until(() -> runsOf(sam).size() == 3);
    assertThat(runsOf(sam)).endsWith("first consumer");
    assertThat(runsOf("lee")).containsExactly("second consumer");
    assertThat(held("lee")).isEqualTo(2);

    retryNow();
    awaitAllHandled();
    assertThat(runsOf("lee")).containsExactly("second consumer", "first worker", "first worker");
    assertNothingLostOrOutOfOrder(Set.of());
  }

  /**
   * G1 and ADR 0008. The old owner's consumer thread is busy for longer than Kafka allows between
   * two polls. Kafka refuses to save its progress, so it never gets as far as the store, where the
   * epoch would stop it. Then it joins the group again and goes on.
   */
  @ParameterizedTest
  @ValueSource(strings = {"classic", "consumer"})
  void theOldOwnerHoldsNothingIfItsPartitionMovesDuringTheHandler(
      String protocol, CapturedOutput output) throws Exception {
    var running = new CountDownLatch(1);
    handler =
        (instance, record) -> {
          if (instance.equals("first")
              && record.value().equals("deposit")
              && record.key().equals("sam")) {
            running.countDown();
            release.await();
            throw new IllegalStateException("boom");
          }
        };
    var shortPollInterval = "spring.kafka.consumer.properties[max.poll.interval.ms]=6000";
    var first = start("first", protocol, shortPollInterval);
    send(0, "sam", "deposit");
    running.await();
    var second = start("second", protocol, shortPollInterval);
    await().atMost(TIMEOUT).until(() -> runsOf("sam").equals(List.of("second consumer")));
    assertThat(second.assigned()).contains(0);

    release.countDown();
    var refused =
        "ORKA could not finish the event at position 0 of %s-0, because of a %s"
            .formatted(topic, CommitFailedException.class.getName());
    await().atMost(TIMEOUT).until(() -> output.getOut().contains(refused));
    awaitOnePartitionEach(first, second);

    send(0, "sam", "withdrawal");
    send(1, "priya", "deposit");
    awaitAllHandled();
    assertThat(query("select state from orka.held_event where topic = ?")).isEmpty();
    assertThat(runsOf("sam")).startsWith("second consumer", "first consumer").hasSize(3);
    var lost =
        runs.stream()
            .filter(run -> run.event().equals(new Event("sam", 0)) && !run.succeeded())
            .collect(toSet());
    assertThat(lost).extracting(Run::by).containsExactly("first consumer");
    assertNothingLostOrOutOfOrder(lost);
  }

  /** G1, G2 and G4: the owner still lists Sam as on hold, until the store tells it otherwise. */
  @ParameterizedTest
  @ValueSource(strings = {"classic", "consumer"})
  void aWorkerLiftsAHoldOfAnotherInstancesPartition(String protocol) throws Exception {
    var first = start("first", protocol);
    failOnBothPartitions();
    var second = start("second", protocol);
    awaitOnePartitionEach(first, second);
    int kept = onlyPartition(first);
    var sam = "sam " + kept;
    send(kept, sam, "withdrawal");
    await().atMost(TIMEOUT).until(() -> held(sam) == 2);
    var before = epochs();

    first.context().getBean(WorkerLifecycle.class).stop();
    retryNow();
    await().atMost(TIMEOUT).until(() -> holds() == 0);
    send(kept, sam, "transfer");
    awaitAllHandled();

    assertThat(runsOf(sam))
        .containsExactly("first consumer", "second worker", "second worker", "first consumer");
    assertThat(epochs()).isEqualTo(before);
    assertNothingLostOrOutOfOrder(Set.of());
  }

  private void failOnBothPartitions() throws Exception {
    send(0, "sam 0", "fail deposit");
    send(1, "sam 1", "fail deposit");
    await().atMost(TIMEOUT).until(() -> holds() == 2);
  }

  private static void awaitOnePartitionEach(Instance first, Instance second) {
    await()
        .atMost(TIMEOUT)
        .until(() -> first.assigned().size() == 1 && second.assigned().size() == 1);
  }

  private static int onlyPartition(Instance instance) {
    return instance.assigned().iterator().next();
  }

  /** Makes every key on hold due. */
  private void retryNow() {
    new JdbcTemplate(database())
        .update("update orka.held_key set next_attempt_at = now() where topic = ?", topic);
  }

  private void awaitAllHandled() {
    await()
        .atMost(TIMEOUT)
        .until(() ->
            runs.stream().filter(Run::succeeded).map(Run::event).toList().containsAll(arrivals)
                && holds() == 0);
  }

  /**
   * Judges the runs of all instances together, once every event is handled.
   *
   * @param ownershipLost the runs that finished after their instance had lost the partition
   */
  private void assertNothingLostOrOutOfOrder(Set<Run> ownershipLost) {
    var history =
        runs.stream()
            .map(run ->
                new OrderChecker.Run(
                    run.event(),
                    run.start(),
                    run.finish(),
                    run.succeeded(),
                    ownershipLost.contains(run)))
            .toList();
    var report = OrderChecker.check(arrivals, history, Map.of(), Set.of());
    assertThat(report.violations()).isEmpty();
    assertThat(report.repeats()).isZero();
    assertThat(
            query(
                """
                select e.record_offset::text from orka.held_event e
                left join orka.held_key k using (group_id, topic, partition, key_hash)
                where topic = ? and e.state = 'HELD' and k.state is null
                """))
        .isEmpty();
  }

  /** Which instance ran the events of a key, and on which kind of thread. */
  private List<String> runsOf(String key) {
    return runs.stream().filter(run -> run.event().key().equals(key)).map(Run::by).toList();
  }

  private int held(String key) {
    return new JdbcTemplate(database())
        .queryForList(
            "select 1 from orka.held_event where topic = ? and state = 'HELD'"
                + " and convert_from(record_key, 'UTF8') = ?",
            topic,
            key)
        .size();
  }

  private int holds() {
    return query("select state from orka.held_key where topic = ?").size();
  }

  private List<String> epochs() {
    return query("select epoch from orka.partition_claim where topic = ? order by partition");
  }

  private List<String> query(String sql) {
    return new JdbcTemplate(database()).queryForList(sql, String.class, topic);
  }

  private static DataSource database() {
    return new DriverManagerDataSource(
        POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
  }

  private void send(int partition, String key, String value) throws Exception {
    var sent = producer.send(new ProducerRecord<>(topic, partition, key, value)).get();
    arrivals.add(new Event(key, sent.offset()));
  }

  private static Map<String, Object> kafka() {
    return Map.of("bootstrap.servers", KAFKA.getBootstrapServers());
  }

  /** The {@code consumer} protocol takes the heartbeat interval from the broker. */
  private Instance start(String name, String protocol, String... settings) {
    var common =
        Stream.of(
            "instance=" + name,
            "topic=" + topic,
            "spring.datasource.url=" + POSTGRES.getJdbcUrl(),
            "spring.datasource.username=" + POSTGRES.getUsername(),
            "spring.datasource.password=" + POSTGRES.getPassword(),
            "spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
            "spring.kafka.consumer.auto-offset-reset=earliest",
            "spring.kafka.consumer.properties[group.protocol]=" + protocol);
    var heartbeat =
        protocol.equals("classic")
            ? Stream.of("spring.kafka.consumer.properties[heartbeat.interval.ms]=500")
            : Stream.<String>empty();
    var properties =
        Stream.of(common, heartbeat, Stream.of(settings))
            .flatMap(each -> each)
            .toArray(String[]::new);
    var context =
        new SpringApplicationBuilder(App.class)
            .properties(properties)
            .initializers(starting -> starting.getBeanFactory().registerSingleton("test", this))
            .run();
    contexts.add(context);
    return new Instance(context, context.getBean(App.class).assigned);
  }

  private static boolean onWorker() {
    return Thread.currentThread().getName().startsWith("orka-");
  }

  @FunctionalInterface
  interface Handler {
    void handle(String instance, ConsumerRecord<String, String> record) throws Exception;
  }

  /**
   * One running instance of the app.
   *
   * @param assigned the partitions that its own rebalance listener knows about
   */
  record Instance(ConfigurableApplicationContext context, Set<Integer> assigned) {}

  /**
   * The number of an event is its position.
   *
   * @param by the instance, and "worker" or "consumer"
   */
  record Run(Event event, String by, Instant start, Instant finish, boolean succeeded) {}

  @SpringBootConfiguration
  @EnableAutoConfiguration
  static class App {

    final Set<Integer> assigned = ConcurrentHashMap.newKeySet();

    @Autowired RebalanceTest test;

    @Value("${instance}")
    String instance;

    @Bean
    ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>>
        watchAssignment() {
      return container ->
          container
              .getContainerProperties()
              .setConsumerRebalanceListener(
                  new ConsumerRebalanceListener() {
                    @Override
                    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                      partitions.forEach(each -> assigned.add(each.partition()));
                    }

                    @Override
                    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                      partitions.forEach(each -> assigned.remove(each.partition()));
                    }
                  });
    }

    @OrderedRetry(initialDelay = "1h", maxDelay = "1h")
    @KafkaListener(id = "payments", groupId = "${topic}", topics = "${topic}")
    void handle(ConsumerRecord<String, String> record) throws Exception {
      var event = new Event(record.key(), record.offset());
      var by = instance + (onWorker() ? " worker" : " consumer");
      var start = Instant.now();
      boolean succeeded = false;
      try {
        test.handler.handle(instance, record);
        succeeded = true;
      } finally {
        test.runs.add(new Run(event, by, start, Instant.now(), succeeded));
      }
    }
  }
}
