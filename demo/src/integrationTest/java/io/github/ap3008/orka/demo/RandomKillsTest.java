package io.github.ap3008.orka.demo;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.github.ap3008.orka.core.testing.OrderChecker.Event;
import io.github.ap3008.orka.core.testing.OrderChecker.Violation;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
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
 * Runs two instances of the demo under steady traffic with random failures, and kills one of them
 * with SIGKILL again and again. Runs only if the system property {@code orka.random.kills} says how
 * often, because each kill takes about 10 seconds. {@code orka.random.seed} repeats a {@link
 * KillPlan}:
 *
 * <pre>{@code
 * ./gradlew :demo:integrationTest --rerun --tests '*.RandomKillsTest' \
 *     -Dorka.random.kills=3
 * }</pre>
 *
 * <p>The output of the apps and the tables of the history are kept in {@code
 * build/reports/random-kills}.
 */
@EnabledIfSystemProperty(named = "orka.random.kills", matches = ".+")
class RandomKillsTest {

  private static final String TOPIC = "random-kills";
  private static final int PARTITIONS = 6;
  private static final Path REPORTS = Path.of("build", "reports", "random-kills");

  private record App(String name, Process process) {}

  private static final KafkaContainer kafka = new Containers().kafka();
  private static final PostgreSQLContainer postgres = new Containers().postgres();
  private static Admin admin;
  private static JdbcTemplate jdbc;

  private final List<App> started = new ArrayList<>();
  private final ExecutorService producer = Executors.newSingleThreadExecutor();
  private Future<List<Event>> traffic;
  private volatile boolean sending = true;

  @BeforeAll
  static void start() throws Exception {
    FileSystemUtils.deleteRecursively(REPORTS);
    Files.createDirectories(REPORTS);
    kafka.start();
    postgres.start();
    admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
    admin.createTopics(List.of(new NewTopic(TOPIC, PARTITIONS, (short) 1))).all().get();
    var database =
        new DriverManagerDataSource(
            postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    jdbc = RunHistory.create(database);
  }

  @AfterAll
  static void close() {
    if (admin != null) admin.close();
    postgres.stop();
    kafka.stop();
  }

  @AfterEach
  void stop() throws Exception {
    started.forEach(app -> app.process().destroyForcibly());
    producer.shutdownNow();
    RunHistory.save(jdbc, REPORTS);
  }

  /** G1, G2, G4 and G5. Every event finishes, and in order, wherever the kills hit. */
  @Test
  void g1G2G4G5EveryEventFinishesInOrder() throws Exception {
    var seed = System.getProperty("orka.random.seed", "");
    var plan = new KillPlan(seed.isEmpty() ? new Random().nextInt(1 << 30) : Long.parseLong(seed));
    var kills = plan.kills(Integer.parseInt(System.getProperty("orka.random.kills")));
    System.out.printf(
        "RANDOM KILLS: starting %d with seed %d, which decides traffic, failures and kill times, but not how the apps interleave%n",
        kills.size(), plan.seed());
    var start = Instant.now();

    var apps = new App[] {launch(plan), launch(plan)};
    traffic = producer.submit(() -> sendUntilStopped(plan.traffic()));
    awaitBothWork(apps[0], apps[1]);
    for (var kill : kills) {
      Thread.sleep(kill.after());
      kill(apps[kill.app()]);
      apps[kill.app()] = launch(plan);
      awaitBothWork(apps[kill.app()], apps[1 - kill.app()]);
    }
    jdbc.update("update failures set active = false");
    sending = false;
    var arrivals = traffic.get(2, TimeUnit.MINUTES);
    Exception unsettled = null;
    try {
      awaitWhileAlive(
          Duration.ofMinutes(5), () -> progressIsAtTheEnd() && count("orka.held_key") == 0);
    } catch (Exception e) {
      unsettled = e;
    }
    for (var app : apps) {
      kill(app);
    }

    var history = KillHistory.judge(arrivals, RunHistory.runs(jdbc), RunHistory.claims(jdbc));
    System.out.printf(
        "RANDOM KILLS: %d with seed %d, took %d s: %s%n",
        kills.size(), plan.seed(), Duration.between(start, Instant.now()).toSeconds(), history);
    Files.write(
        REPORTS.resolve("violations.txt"),
        history.report().violations().stream().map(Violation::toString).toList());
    if (unsettled != null) {
      throw unsettled;
    }
    assertTrue(history.report().violations().isEmpty(), history::toString);
    assertEquals(arrivals.size(), count("ledger"));
  }

  private App launch(KillPlan plan) throws Exception {
    var name = "app-" + (started.size() + 1);
    jdbc.update("insert into apps (name) values (?)", name);
    var process =
        DemoProcess.start(
            KillableApp.class,
            REPORTS.resolve(name + ".log"),
            kafka,
            postgres,
            postgres.getJdbcUrl(),
            TOPIC,
            "-Dtest.pid=" + ProcessHandle.current().pid(),
            "--demo.partitions=" + PARTITIONS,
            "--demo.instance-id=" + name,
            "--spring.datasource.hikari.data-source-properties.ApplicationName=" + name,
            "--kills.seed=" + plan.seed());
    var app = new App(name, process);
    started.add(app);
    return app;
  }

  /** 137 is SIGKILL, so an app that had already died by itself fails the test. */
  private static void kill(App app) throws Exception {
    assertTrue(app.process().destroyForcibly().waitFor(10, TimeUnit.SECONDS));
    assertEquals(137, app.process().exitValue());
    jdbc.update("update apps set died = nextval('step') where name = ?", app.name());
  }

  /**
   * Waits until the newest app has handled an event as an owner, and the other one an event after
   * that. Kafka gives the newest app partitions only once every living app has rejoined the group,
   * so both own partitions then.
   */
  private void awaitBothWork(App newest, App other) {
    awaitWhileAlive(
        Duration.ofMinutes(3),
        () ->
            jdbc.queryForObject(
                """
                select exists (
                  select from runs where app = ? and not worker and finished is not null and started >
                    (select min(finished) from runs where app = ? and not worker))
                """,
                Boolean.class,
                other.name(),
                newest.name()));
  }

  /** Fails at once if an app dies by itself or the traffic ends too early. */
  private void awaitWhileAlive(Duration limit, Callable<Boolean> condition) {
    await()
        .atMost(limit)
        .failFast(() -> {
          if (sending && traffic.isDone()) {
            fail("The traffic ended early after " + traffic.get().size() + " events");
          }
          assertEquals(2, started.stream().filter(app -> app.process().isAlive()).count());
        })
        .until(condition);
  }

  /** Sends on schedule from this process, and returns the events once Kafka has them all. */
  private List<Event> sendUntilStopped(Traffic traffic) throws InterruptedException {
    var producers =
        new DefaultKafkaProducerFactory<String, PaymentEvent>(
            Map.of("bootstrap.servers", kafka.getBootstrapServers()),
            new StringSerializer(),
            new JacksonJsonSerializer<>());
    try {
      var generator = new TrafficGenerator(new KafkaTemplate<>(producers), TOPIC);
      var sent = new ArrayList<Event>();
      var sends = new ArrayList<CompletableFuture<?>>();
      var events = traffic.stream().iterator();
      var start = Instant.now();
      while (sending) {
        var scheduled = traffic.timeOf(sent.size(), start);
        Thread.sleep(Duration.between(Instant.now(), scheduled));
        var event = events.next();
        sends.add(generator.send(event, scheduled));
        sent.add(new Event(event.customer(), event.sequenceNumber()));
      }
      CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).join();
      return sent;
    } finally {
      producers.destroy();
    }
  }

  private static boolean progressIsAtTheEnd() throws Exception {
    var progress = admin.listConsumerGroupOffsets(TOPIC).partitionsToOffsetAndMetadata().get();
    var ends =
        admin.listOffsets(
            IntStream.range(0, PARTITIONS)
                .boxed()
                .collect(
                    Collectors.toMap(i -> new TopicPartition(TOPIC, i), i -> OffsetSpec.latest())));
    for (var end : ends.all().get().entrySet()) {
      var saved = progress.get(end.getKey());
      if (saved == null || saved.offset() != end.getValue().offset()) {
        return false;
      }
    }
    return true;
  }

  private static int count(String table) {
    return jdbc.queryForObject("select count(*) from " + table, Integer.class);
  }
}
