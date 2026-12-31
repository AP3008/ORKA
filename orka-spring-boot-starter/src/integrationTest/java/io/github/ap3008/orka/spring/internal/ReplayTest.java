package io.github.ap3008.orka.spring.internal;

import static java.util.stream.Collectors.toMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.testing.OrderChecker;
import io.github.ap3008.orka.core.testing.OrderChecker.Event;
import io.github.ap3008.orka.core.testing.TestVersions;
import io.github.ap3008.orka.spring.OrderedRetry;
import io.github.ap3008.orka.spring.OrkaOperations;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.RangeAssignor;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Moves a group's progress back as a team would (ADR 0009): stops the app, resets the group with
 * Kafka's admin client and starts the app again.
 *
 * <p>Each partition gets the same events. Sam's are 0, 2 and 4, Priya's 1, 3 and 5. Event 2 fails,
 * so 2 and 4 are held, and a replay from 0 ends at 4. The first retry comes after an hour, so held
 * events run only after {@link #makeHeldEventsDue}, and never before a replay is noticed.
 */
@Timeout(180)
@ExtendWith(OutputCaptureExtension.class)
class ReplayTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(60);
  private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");
  private static final PostgreSQLContainer POSTGRES = TestVersions.postgres();

  private static KafkaProducer<String, String> producer;
  private static Admin admin;
  private static JdbcTemplate jdbc;

  /** Also the name of the consumer group. */
  private final String topic = "t" + UUID.randomUUID();

  private final List<Event> arrivals = new ArrayList<>();
  private int partitions;

  @BeforeAll
  static void startContainers() {
    Startables.deepStart(KAFKA, POSTGRES).join();
    Map<String, Object> kafka = Map.of("bootstrap.servers", KAFKA.getBootstrapServers());
    producer = new KafkaProducer<>(kafka, new StringSerializer(), new StringSerializer());
    admin = Admin.create(kafka);
    jdbc =
        new JdbcTemplate(
            new DriverManagerDataSource(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword()));
    jdbc.execute(
        "create sequence moments; create table runs (topic text, instance text, partition int,"
            + " key text, position bigint, worker boolean,"
            + " started bigint default nextval('moments'), finished bigint,"
            + " succeeded boolean default false)");
  }

  @AfterAll
  static void stopContainers() {
    producer.close();
    admin.close();
    KAFKA.stop();
    POSTGRES.stop();
  }

  /** G5. Events 2 and 4 had been held and handled, and ORKA still has them stored. */
  @Test
  void runsEverythingAgainWhenNothingIsOnHold(CapturedOutput output) throws Exception {
    sendAndHoldSamsEvents(1);
    try (var app = start("handles what is held")) {
      makeHeldEventsDue();
      await().atMost(TIMEOUT).until(() -> held().isEmpty());
    }
    assertThat(stored("DONE")).containsExactly(2L, 4L);

    resetProgress();
    try (var app = start("replays")) {
      awaitRun("replays", 0, 5);
    }

    assertThat(order("replays", 0))
        .containsExactly(
            "0 consumer", "1 consumer", "2 consumer", "3 consumer", "4 consumer", "5 consumer");
    assertInOrder();
    assertThat(replayLines(output.getOut())).containsExactly(started(0), ended(0));
  }

  /** G1, G2 and G5. An ordinary restart comes first, and must not look like a replay. */
  @Test
  void runsOlderEventsBeforeTheHeldOnes(CapturedOutput output) throws Exception {
    sendAndHoldSamsEvents(1);
    send(0, "priya");
    try (var app = start("restarts")) {
      awaitRun("restarts", 0, 6);
    }
    assertThat(order("restarts", 0)).containsExactly("6 consumer");
    assertThat(replayLines(output.getOut())).isEmpty();

    resetProgress();
    try (var app = start("replays", "block-at=3")) {
      await().atMost(TIMEOUT).until(() -> blocked().equals(List.of(0)));
      makeHeldEventsDue();
      await()
          .during(Duration.ofSeconds(3))
          .atMost(TIMEOUT)
          .until(() -> order("replays", 0).equals(List.of("1 consumer", "3 consumer")));
      release(app);
      awaitRun("replays", 0, 6);
      await().atMost(TIMEOUT).until(() -> held().isEmpty());
    }

    assertThat(order("replays", 0, "consumer"))
        .containsExactly("1 consumer", "3 consumer", "5 consumer", "6 consumer");
    assertThat(order("replays", 0, "worker")).containsExactly("0 worker", "2 worker", "4 worker");
    assertInOrder();
    assertThat(replayLines(output.getOut())).containsExactly(started(0), ended(0));
  }

  /** G1, G2 and G5. */
  @Test
  void aKeyThatNeedsAttentionStillNeedsItAfterTheReplay(CapturedOutput output) throws Exception {
    sendAndHoldSamsEvents(1, "attempts=1");
    resetProgress();

    try (var app = start("replays", "attempts=1")) {
      awaitRun("replays", 0, 5);
      var operations = app.getBean(OrkaOperations.class);
      var keys = operations.list(topic, topic, true, null, 10);
      assertThat(keys).hasSize(1);
      assertThat(keys.getFirst().oldestPosition()).isZero();
      assertThat(stored("HELD")).containsExactly(0L, 2L, 4L);
      assertThat(order("replays", 0)).containsExactly("1 consumer", "3 consumer", "5 consumer");
      assertInOrder();

      operations.retry(keys.getFirst().id());
      await().atMost(TIMEOUT).until(() -> held().isEmpty());
    }

    assertThat(order("replays", 0))
        .containsExactly(
            "1 consumer", "3 consumer", "5 consumer", "0 worker", "2 worker", "4 worker");
    assertInOrder();
    assertThat(replayLines(output.getOut())).containsExactly(started(0), ended(0));
  }

  /**
   * G1, G2 and G5. The app is a process of its own that ends by SIGKILL while event 3 runs, so
   * event 1 has been handled again, and event 4 has yet to end the replay. Progress is saved after
   * each batch, so event 1 then runs once more.
   */
  @Test
  void goesOnWithTheReplayAfterTheAppWasKilled(@TempDir Path directory, CapturedOutput output)
      throws Exception {
    sendAndHoldSamsEvents(1);
    resetProgress();
    var log = directory.resolve("killed.log");
    var command =
        new ArrayList<>(
            List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx192m",
                "-XX:ActiveProcessorCount=2",
                "-cp",
                System.getProperty("orka.withoutMicrometer"),
                App.class.getName()));
    command.addAll(List.of(settings("killed", "block-at=3")));
    var process =
        new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
    try {
      await()
          .atMost(TIMEOUT)
          .failFast(() -> assertThat(process.isAlive()).as(Files.readString(log)).isTrue())
          .until(() -> blocked().equals(List.of(0)));
      assertThat(order("killed", 0)).containsExactly("1 consumer", "3 consumer");
      assertThat(replaying()).containsExactly(0);
      assertThat(process.destroyForcibly().waitFor(10, TimeUnit.SECONDS)).isTrue();
      assertThat(process.exitValue()).isEqualTo(137);
    } finally {
      process.destroyForcibly();
    }
    assertThat(
            jdbc.update(
                "update runs set finished = nextval('moments') where topic = ? and finished is null",
                topic))
        .isEqualTo(1);
    assertThat(replaying()).containsExactly(0);
    makeHeldEventsDue();

    try (var app = start("continues")) {
      awaitRun("continues", 0, 5);
      await().atMost(TIMEOUT).until(() -> held().isEmpty());
    }

    assertThat(order("continues", 0, "consumer"))
        .containsExactly("1 consumer", "3 consumer", "5 consumer");
    assertThat(order("continues", 0, "worker")).containsExactly("0 worker", "2 worker", "4 worker");
    assertInOrder();
    assertThat(replayLines(Files.readString(log))).containsExactly(started(0));
    assertThat(replayLines(output.getOut())).containsExactly(ended(0));
  }

  /**
   * G1, G2 and G5. The first instance stops both partitions after event 1. The assignor sorts by
   * client id, so partition 0 then moves to the second one, which runs event 3 before the replay
   * ends at 4. Partition 1 stays.
   */
  @Test
  void aReplayGoesOnWhenItsPartitionMovesToAnotherInstance(CapturedOutput output) throws Exception {
    sendAndHoldSamsEvents(2);
    resetProgress();

    try (var first = start("z", "block-at=1", "spring.kafka.consumer.max-poll-records=1")) {
      var listener = listener(first);
      for (int i = 0; i < 2; i++) {
        await().atMost(TIMEOUT).until(() -> blocked().size() == 1);
        int partition = blocked().getFirst();
        listener.pausePartition(new TopicPartition(topic, partition));
        release(first);
        awaitRun("z", partition, 1);
      }
      assertThat(replaying()).containsExactly(0, 1);

      try (var second = start("a")) {
        awaitRun("a", 0, 5);
        var stays = new TopicPartition(topic, 1);
        await()
            .atMost(TIMEOUT)
            .until(() -> Set.of(stays).equals(Set.copyOf(listener.getAssignedPartitions())));
        listener.resumePartition(stays);
        awaitRun("z", 1, 5);
        assertThat(replaying()).isEmpty();

        makeHeldEventsDue();
        await().atMost(TIMEOUT).until(() -> held().isEmpty());
      }
    }

    assertThat(order("z", 0, "consumer")).containsExactly("1 consumer");
    assertThat(order("a", 0, "consumer")).containsExactly("3 consumer", "5 consumer");
    assertThat(order("z", 1, "consumer")).containsExactly("1 consumer", "3 consumer", "5 consumer");
    assertThat(order("a", 1, "consumer")).isEmpty();
    assertInOrder();
    assertThat(replayLines(output.getOut()))
        .containsExactlyInAnyOrder(started(0), started(1), ended(0), ended(1));
  }

  private void sendAndHoldSamsEvents(int partitions, String... settings) throws Exception {
    this.partitions = partitions;
    admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
    for (int partition = 0; partition < partitions; partition++) {
      for (int i = 0; i < 3; i++) {
        send(partition, "sam");
        send(partition, "priya");
      }
    }
    var all = Stream.concat(Stream.of("fail-at=2"), Stream.of(settings)).toArray(String[]::new);
    try (var app = start("holds", all)) {
      for (int partition = 0; partition < partitions; partition++) {
        awaitRun("holds", partition, 5);
      }
    }
    assertThat(held()).hasSize(2 * partitions);
  }

  /** Each partition has a Sam and a Priya of its own. */
  private void send(int partition, String name) throws Exception {
    var key = name + partition;
    var sent = producer.send(new ProducerRecord<>(topic, partition, key, "payment")).get();
    arrivals.add(new Event(key, sent.offset()));
  }

  /** Kafka refuses a reset while the group has members. */
  private void resetProgress() throws Exception {
    await()
        .atMost(TIMEOUT)
        .until(() ->
            admin.describeConsumerGroups(List.of(topic)).all().get().get(topic).groupState()
                == GroupState.EMPTY);
    var start =
        IntStream.range(0, partitions)
            .boxed()
            .collect(
                toMap(
                    partition -> new TopicPartition(topic, partition),
                    partition -> new OffsetAndMetadata(0)));
    admin.alterConsumerGroupOffsets(topic, start).all().get();
  }

  private void makeHeldEventsDue() {
    jdbc.update("update orka.held_key set next_attempt_at = now() where topic = ?", topic);
  }

  private void awaitRun(String instance, int partition, long position) {
    await()
        .atMost(TIMEOUT)
        .until(() ->
            jdbc.queryForObject(
                    "select count(*) from runs where topic = ? and instance = ? and partition = ?"
                        + " and position = ? and succeeded",
                    Integer.class,
                    topic,
                    instance,
                    partition,
                    position)
                == 1);
  }

  /** The partitions of the runs that haven't finished. */
  private List<Integer> blocked() {
    return jdbc.queryForList(
        "select partition from runs where topic = ? and finished is null", Integer.class, topic);
  }

  private static void release(ConfigurableApplicationContext app) {
    app.getBean(App.class).release.release();
  }

  private List<Integer> replaying() {
    return jdbc.queryForList(
        "select partition from orka.partition_claim where topic = ? and replay_until is not null"
            + " order by partition",
        Integer.class,
        topic);
  }

  private List<Long> stored(String state) {
    return jdbc.queryForList(
        "select record_offset from orka.held_event where topic = ? and state = ?"
            + " order by record_offset",
        Long.class,
        topic,
        state);
  }

  private Set<Event> held() {
    return Set.copyOf(
        jdbc.query(
            "select convert_from(record_key, 'UTF8'), record_offset from orka.held_event"
                + " where topic = ? and state = 'HELD'",
            (row, number) -> new Event(row.getString(1), row.getLong(2)),
            topic));
  }

  private List<String> order(String instance, int partition) {
    return jdbc.queryForList(
        "select position || case when worker then ' worker' else ' consumer' end from runs"
            + " where topic = ? and instance = ? and partition = ? order by started",
        String.class,
        topic,
        instance,
        partition);
  }

  private List<String> order(String instance, int partition, String thread) {
    return order(instance, partition).stream().filter(run -> run.endsWith(thread)).toList();
  }

  /**
   * Checks the runs of all instances since the first start. None of them had lost its partition: a
   * paused one gives it up only between two events, and the killed one had it until its end.
   */
  private void assertInOrder() {
    var history =
        jdbc.query(
            "select * from runs where topic = ? order by started",
            (row, number) ->
                new OrderChecker.Run(
                    new Event(row.getString("key"), row.getLong("position")),
                    Instant.ofEpochMilli(row.getLong("started")),
                    Instant.ofEpochMilli(row.getLong("finished")),
                    row.getBoolean("succeeded"),
                    false),
            topic);
    assertThat(OrderChecker.check(arrivals, history, Map.of(), held()).violations()).isEmpty();
  }

  /** The lines about a replay of this topic, from ORKA's name on. */
  private List<String> replayLines(String output) {
    return output
        .lines()
        .filter(line -> line.contains("ORKA") && line.contains("the replay of"))
        .filter(line -> line.contains(topic))
        .map(line -> line.substring(line.indexOf("ORKA")))
        .toList();
  }

  private String started(int partition) {
    return "ORKA started the replay of %s from position 0 up to position 4."
        .formatted(new GroupPartition(topic, topic, partition));
  }

  private String ended(int partition) {
    return "ORKA ended the replay of %s at position 4."
        .formatted(new GroupPartition(topic, topic, partition));
  }

  private static MessageListenerContainer listener(ConfigurableApplicationContext app) {
    return app.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer("payments");
  }

  private ConfigurableApplicationContext start(String instance, String... settings) {
    return SpringApplication.run(App.class, settings(instance, settings));
  }

  private String[] settings(String instance, String... settings) {
    var common =
        Stream.of(
            "instance=" + instance,
            "topic=" + topic,
            "spring.flyway.enabled=false",
            "spring.datasource.url=" + POSTGRES.getJdbcUrl(),
            "spring.datasource.username=" + POSTGRES.getUsername(),
            "spring.datasource.password=" + POSTGRES.getPassword(),
            "spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
            "spring.kafka.consumer.auto-offset-reset=earliest",
            "spring.kafka.consumer.client-id=" + instance.replace(' ', '-'),
            "spring.kafka.consumer.properties[group.protocol]=classic",
            "spring.kafka.consumer.properties[partition.assignment.strategy]="
                + RangeAssignor.class.getName(),
            "spring.kafka.consumer.properties[session.timeout.ms]=6000",
            "spring.kafka.consumer.properties[heartbeat.interval.ms]=500");
    return Stream.concat(common, Stream.of(settings))
        .map(setting -> "--" + setting)
        .toArray(String[]::new);
  }

  /**
   * Writes its runs to PostgreSQL, where they survive a SIGKILL. A sequence orders them, because a
   * clock can step back between the start and the finish of a run.
   */
  @SpringBootConfiguration
  @EnableAutoConfiguration
  static class App {

    /** Lets one event go on that waits at {@code block-at}. */
    final Semaphore release = new Semaphore(0);

    private final JdbcTemplate jdbc;
    private final String instance;
    private final long failAt;
    private final long blockAt;

    App(
        JdbcTemplate jdbc,
        @Value("${instance}") String instance,
        @Value("${fail-at:-1}") long failAt,
        @Value("${block-at:-1}") long blockAt) {
      this.jdbc = jdbc;
      this.instance = instance;
      this.failAt = failAt;
      this.blockAt = blockAt;
    }

    public static void main(String[] args) {
      SpringApplication.run(App.class, args);
    }

    @OrderedRetry(maxAttempts = "${attempts:100}", initialDelay = "1h", maxDelay = "1h")
    @KafkaListener(id = "payments", groupId = "${topic}", topics = "${topic}")
    void handle(ConsumerRecord<String, String> record) throws Exception {
      boolean worker = Thread.currentThread().getName().startsWith("orka-");
      var run =
          jdbc.queryForObject(
              "insert into runs (topic, instance, partition, key, position, worker)"
                  + " values (?, ?, ?, ?, ?, ?) returning started",
              Long.class,
              record.topic(),
              instance,
              record.partition(),
              record.key(),
              record.offset(),
              worker);
      boolean succeeded = false;
      try {
        if (!worker && record.offset() == blockAt) {
          release.acquire();
        }
        if (!worker && record.offset() == failAt) {
          throw new IllegalStateException("boom");
        }
        succeeded = true;
      } finally {
        jdbc.update(
            "update runs set finished = nextval('moments'), succeeded = ? where started = ?",
            succeeded,
            run);
      }
    }
  }
}
