package io.github.ap3008.orka.demo;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.core.testing.OrderChecker.Event;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.util.FileSystemUtils;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Freezes an app with SIGSTOP inside the handler, lets another one finish the customer's events,
 * and wakes it with SIGCONT. Runs only if the system property {@code orka.test.frozen} is {@code
 * true}, because each test takes about a minute. One at a time:
 *
 * <pre>{@code
 * ./gradlew :demo:integrationTest --rerun --tests '*.FrozenInstanceTest.*Owner*' \
 *     -Dorka.test.frozen=true
 * }</pre>
 *
 * <p>The output of the apps and the tables of the history are kept in {@code
 * build/reports/frozen-instances}.
 */
@EnabledIfSystemProperty(named = "orka.test.frozen", matches = "true")
class FrozenInstanceTest {

  private static final Path REPORTS = Path.of("build", "reports", "frozen-instances");
  private static final String OLD = "app-1";
  private static final String NEW = "app-2";

  /**
   * The triggers note every committed change of ORKA's tables and which app made it, by its
   * connection's name, in the same transaction.
   */
  private static final String CHANGES =
      """
      create table blocked (app text not null, worker boolean not null);
      create table changes (
        changed text not null,
        operation text not null,
        app text not null default current_setting('application_name'),
        step bigint not null default nextval('public.step')
      );
      create function log_change() returns trigger language plpgsql as $$
        begin
          insert into public.changes (changed, operation) values (tg_table_name, tg_op);
          return null;
        end $$;
      create trigger log_change after insert or update or delete on orka.partition_claim
        for each row execute function log_change();
      create trigger log_change after insert or update or delete on orka.held_key
        for each row execute function log_change();
      create trigger log_change after insert or update or delete on orka.held_event
        for each row execute function log_change();
      update failures set active = false;
      """;

  private static final KafkaContainer kafka = new Containers().kafka();
  private static final PostgreSQLContainer postgres = new Containers().postgres();
  private static Admin admin;
  private static DefaultKafkaProducerFactory<String, PaymentEvent> producers;

  private final List<Process> started = new ArrayList<>();
  private final List<Event> sent = new ArrayList<>();
  private String name;
  private Path reports;
  private String url;
  private JdbcTemplate jdbc;

  @BeforeAll
  static void start() throws Exception {
    FileSystemUtils.deleteRecursively(REPORTS);
    kafka.start();
    postgres.start();
    admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
    producers =
        new DefaultKafkaProducerFactory<>(
            Map.of("bootstrap.servers", kafka.getBootstrapServers()),
            new StringSerializer(),
            new JacksonJsonSerializer<>());
  }

  @AfterAll
  static void close() {
    if (producers != null) producers.destroy();
    if (admin != null) admin.close();
    postgres.stop();
    kafka.stop();
  }

  /** SIGKILL also ends a process that is still frozen. */
  @AfterEach
  void stop() throws Exception {
    started.forEach(Process::destroyForcibly);
    if (jdbc != null) {
      RunHistory.save(jdbc, reports);
      Files.write(
          reports.resolve("changes.txt"),
          jdbc.queryForList("select t::text from changes t order by step", String.class));
    }
  }

  /** G5. The old owner's run fails after another owner has finished the customer's events. */
  @Test
  void g5FrozenOwnerStoresNothing() throws Exception {
    wakeTooLate(false);
  }

  /** G5. The old worker's run succeeds after another worker has finished the customer's events. */
  @Test
  void g5FrozenWorkersResultIsThrownAway() throws Exception {
    wakeTooLate(true);

    assertEquals(
        List.of(true),
        jdbc.queryForList(
            "select expired from claims where customer = 'sam' and app = ? order by step limit 1",
            Boolean.class,
            NEW));
  }

  /**
   * While the old app is frozen, the new one goes on to Sam's third event, and keeps its lease
   * until the old one has woken up. So a late result has a hold that it could damage.
   */
  private void wakeTooLate(boolean worker) throws Exception {
    var role = worker ? "worker" : "owner";
    create("frozen-" + role);
    block(OLD, worker);
    var old = launch(OLD);
    send("sam", 1);
    send("priya", 1);
    send("sam", 2);
    awaitRun(OLD, 1, worker);
    if (worker) {
      awaitWhileAlive(() -> savedProgress().getLast() == 3);
    }
    signal(old, "STOP");
    await().atMost(Duration.ofSeconds(10)).until(() -> state(old).startsWith("T"));
    assertEquals(1, unfinishedRuns(OLD, 1, worker));

    var other = launch(NEW);
    awaitWhileAlive(() ->
        count("runs where customer = 'sam' and succeeded and worker and app = '" + NEW + "'") == 2
            && count("orka.held_key") == 0);
    block(NEW, true);
    send("sam", 3);
    awaitRun(NEW, 3, true);
    awaitWhileAlive(() -> savedProgress().getLast() == 4);
    awaitMembers(1);
    assertEquals(
        0,
        count("pg_stat_activity where xact_start is not null and application_name = '" + OLD + "'"),
        "the frozen app has an open transaction");
    assertTrue(state(old).startsWith("T"));

    var progress = savedProgress();
    unblock(OLD);
    long woken = jdbc.queryForObject("select nextval('step')", Long.class);
    signal(old, "CONT");
    awaitWhileAlive(() -> unfinishedRuns(OLD, 1, worker) == 0);
    awaitMembers(2);
    unblock(NEW);
    awaitWhileAlive(() -> count("orka.held_key") == 0);
    kill(other);
    awaitMembers(1);
    assertEquals(List.of(), oldAppsChangesSince(woken));
    assertEquals(progress, savedProgress());

    send("sam", 4);
    send("priya", 2);
    awaitWhileAlive(() ->
        count("ledger") == sent.size()
            && count("orka.held_key") == 0
            && savedProgress().getLast() == sent.size());
    assertEquals("UPDATE partition_claim", oldAppsChangesSince(woken).getFirst());
    assertTrue(oldAppsChangesSince(woken).contains("INSERT held_event"));
    assertEquals(
        1,
        count("runs where sequence_number = 4 and worker and succeeded and app = '" + OLD + "'"));
    kill(old);
    checkOnlyTheFrozenRunWasLate(role, worker, woken);
  }

  private void checkOnlyTheFrozenRunWasLate(String role, boolean worker, long woken) {
    var runs = RunHistory.runs(jdbc);
    var claims = RunHistory.claims(jdbc);
    var history = KillHistory.judge(sent, runs, claims);
    System.out.printf("FROZEN INSTANCE: %s: %s%n", role, history);
    assertEquals(List.of(), history.report().violations());
    assertEquals(1, history.report().excluded());
    var frozen =
        runs.stream()
            .filter(run ->
                run.app().equals(OLD)
                    && run.event().equals(new Event("sam", 1))
                    && run.worker() == worker)
            .toList();
    assertEquals(1, frozen.size());
    assertEquals(worker, frozen.getFirst().succeeded());
    assertTrue(frozen.getFirst().finish().toEpochMilli() > woken);
    var others = new ArrayList<>(runs);
    others.removeAll(frozen);
    assertEquals(0, KillHistory.judge(sent, others, claims).report().excluded());
  }

  private void create(String name) throws Exception {
    this.name = name;
    reports = Files.createDirectories(REPORTS.resolve(name));
    admin.createTopics(List.of(new NewTopic(name, 1, (short) 1))).all().get();
    new JdbcTemplate(database(postgres.getJdbcUrl())).execute("create database \"" + name + "\"");
    url = postgres.getJdbcUrl().replace("/" + postgres.getDatabaseName(), "/" + name);
    jdbc = RunHistory.create(database(url));
    jdbc.execute(CHANGES);
  }

  private static DriverManagerDataSource database(String url) {
    return new DriverManagerDataSource(url, postgres.getUsername(), postgres.getPassword());
  }

  private Process launch(String app) throws Exception {
    jdbc.update("insert into apps (name) values (?)", app);
    var process =
        DemoProcess.start(
            FreezableApp.class,
            reports.resolve(app + ".log"),
            kafka,
            postgres,
            url,
            name,
            "-Dtest.pid=" + ProcessHandle.current().pid(),
            "--demo.setup=orka",
            "--demo.partitions=1",
            "--demo.instance-id=" + app,
            "--spring.datasource.hikari.data-source-properties.ApplicationName=" + app,
            "--kills.seed=0");
    started.add(process);
    return process;
  }

  private void kill(Process app) throws Exception {
    assertTrue(app.destroyForcibly().waitFor(10, TimeUnit.SECONDS));
    assertEquals(137, app.exitValue());
    started.remove(app);
  }

  private static void signal(Process app, String signal) throws Exception {
    assertEquals(0, new ProcessBuilder("kill", "-" + signal, "" + app.pid()).start().waitFor());
  }

  /** What {@code ps} says. It starts with T if the process is stopped. */
  private static String state(Process app) throws Exception {
    var ps = new ProcessBuilder("ps", "-o", "state=", "-p", "" + app.pid()).start();
    return new String(ps.getInputStream().readAllBytes(), UTF_8).strip();
  }

  private void send(String customer, long number) {
    var event = new PaymentEvent(UUID.randomUUID(), customer, BigDecimal.TEN, number);
    new TrafficGenerator(new KafkaTemplate<>(producers), name).send(event, Instant.now()).join();
    sent.add(new Event(customer, number));
  }

  private void block(String app, boolean worker) {
    jdbc.update("insert into blocked values (?, ?)", app, worker);
  }

  private void unblock(String app) {
    jdbc.update("delete from blocked where app = ?", app);
  }

  /** Waits until a run of Sam's event is inside the handler. */
  private void awaitRun(String app, long number, boolean worker) {
    awaitWhileAlive(() -> unfinishedRuns(app, number, worker) == 1);
  }

  private int unfinishedRuns(String app, long number, boolean worker) {
    return jdbc.queryForObject(
        """
        select count(*) from runs
        where customer = 'sam' and finished is null
          and app = ? and sequence_number = ? and worker = ?
        """,
        Integer.class,
        app,
        number,
        worker);
  }

  /** Waits until the group has this many apps and one of them has the partition. */
  private void awaitMembers(int members) {
    awaitWhileAlive(() -> {
      var group = admin.describeConsumerGroups(List.of(name)).describedGroups().get(name).get();
      return group.groupState() == GroupState.STABLE && group.members().size() == members;
    });
  }

  /** Fails at once if an app dies by itself. */
  private void awaitWhileAlive(Callable<Boolean> condition) {
    await()
        .atMost(Duration.ofMinutes(2))
        .failFast(() -> assertTrue(started.stream().allMatch(Process::isAlive)))
        .until(condition);
  }

  private List<String> oldAppsChangesSince(long step) {
    return jdbc.queryForList(
        "select operation || ' ' || changed from changes where app = ? and step > ? order by step",
        String.class,
        OLD,
        step);
  }

  /**
   * Every position that anyone ever saved for the group, oldest first, read from the topic where
   * Kafka keeps them. So a position that was saved and then overwritten can't be missed.
   */
  private List<Long> savedProgress() throws Exception {
    var topic = "__consumer_offsets";
    var partitions =
        admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).partitions().stream()
            .map(partition -> new TopicPartition(topic, partition.partition()))
            .toList();
    var saved = new ArrayList<Long>();
    try (var consumer =
        new KafkaConsumer<>(
            Map.of("bootstrap.servers", kafka.getBootstrapServers()),
            new ByteArrayDeserializer(),
            new ByteArrayDeserializer())) {
      consumer.assign(partitions);
      consumer.seekToBeginning(partitions);
      var ends = consumer.endOffsets(partitions);
      while (partitions.stream().anyMatch(it -> consumer.position(it) < ends.get(it))) {
        for (var record : consumer.poll(Duration.ofMillis(100))) {
          if (isProgressOfThisGroup(ByteBuffer.wrap(record.key()))) {
            saved.add(ByteBuffer.wrap(record.value()).getLong(Short.BYTES));
          }
        }
      }
    }
    return saved;
  }

  /** Versions 0 and 1 of a key are a group and a partition. Others are about the group itself. */
  private boolean isProgressOfThisGroup(ByteBuffer key) {
    return key.getShort() <= 1 && text(key).equals(name);
  }

  private static String text(ByteBuffer buffer) {
    var bytes = new byte[buffer.getShort()];
    buffer.get(bytes);
    return new String(bytes, UTF_8);
  }

  private int count(String from) {
    return jdbc.queryForObject("select count(*) from " + from, Integer.class);
  }
}
