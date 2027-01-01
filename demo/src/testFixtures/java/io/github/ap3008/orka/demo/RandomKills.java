package io.github.ap3008.orka.demo;

import static io.github.ap3008.orka.core.testing.OrderChecker.Guarantee.G1_NO_LOSS;
import static io.github.ap3008.orka.core.testing.OrderChecker.Guarantee.G2_ORDER_PER_KEY;
import static io.github.ap3008.orka.core.testing.OrderChecker.Guarantee.G5_REPEATS_IN_ORDER;

import io.github.ap3008.orka.core.testing.OrderChecker.Event;
import io.github.ap3008.orka.core.testing.OrderChecker.Violation;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.support.PropertiesLoaderUtils;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Runs two instances of the demo under steady traffic with random failures, and kills one of them
 * with SIGKILL again and again. Kafka and PostgreSQL must be new.
 */
public final class RandomKills implements AutoCloseable {

  private static final int PARTITIONS = 6;
  private static final String TOPIC = "random-kills";
  private static final String ORKA = "orka";

  /**
   * What came of it.
   *
   * @param finished whether every event was finished in time. If not, the unfinished ones are in
   *     {@code lost}.
   * @param outOfOrder events that started before an earlier one of their customer had succeeded
   * @param gaps successful runs whose next successful run of the same customer skipped an event,
   *     and customers whose last successful run isn't their newest event. Mostly another view of
   *     the same broken order, but it also finds repeats out of order.
   * @param repeats successful runs of events that had already succeeded. A run that was cut short
   *     doesn't count as successful, even if it had its effect.
   * @param lateRuns runs by an app that had lost its partition or lease, or null without ORKA,
   *     where nothing shows who had it
   * @param ledgerRows events that had their effect
   */
  public record Outcome(
      boolean finished,
      int sent,
      int lost,
      int outOfOrder,
      int gaps,
      int repeats,
      Integer lateRuns,
      int ledgerRows,
      long seconds,
      List<Kill> kills) {}

  private record App(String name, Process process) {}

  private final String setup;
  private final KillPlan plan;
  private final KafkaContainer kafka;
  private final PostgreSQLContainer postgres;
  private final Path folder;
  private final Admin admin;
  private final JdbcTemplate jdbc;
  private final List<App> started = new ArrayList<>();
  private final ExecutorService producer = Executors.newSingleThreadExecutor();
  private Future<List<Event>> traffic;
  private volatile boolean sending = true;

  /**
   * @param setup the demo's setup
   * @param folder gets the output of the apps and the tables of the history
   */
  public RandomKills(
      String setup,
      KillPlan plan,
      KafkaContainer kafka,
      PostgreSQLContainer postgres,
      Path folder) {
    this.setup = setup;
    this.plan = plan;
    this.kafka = kafka;
    this.postgres = postgres;
    this.folder = folder;
    admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
    jdbc =
        RunHistory.create(
            new DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()));
  }

  /**
   * What the apps of a setup get on top of {@link DemoProcess#SETTINGS}, apart from their names.
   */
  private static Map<String, String> settings(String setup, KillPlan plan) {
    var settings = new TreeMap<String, String>();
    settings.put("demo.setup", setup);
    settings.put("demo.partitions", "" + PARTITIONS);
    settings.put("spring.kafka.listener.concurrency", "3");
    settings.put("kills.seed", "" + plan.seed());
    settings.put("kills.work-millis", "20");
    return settings;
  }

  /**
   * Everything that decides how an app of a setup runs, for a result file: what it gets, the rest
   * of the demo's own file, and the options of the JVM.
   */
  public static Map<String, String> allSettings(String setup, KillPlan plan) throws IOException {
    var all = new TreeMap<String, String>();
    PropertiesLoaderUtils.loadProperties(new ClassPathResource("application.properties"))
        .forEach((name, value) -> all.put((String) name, (String) value));
    all.keySet()
        .removeIf(name ->
            name.startsWith("spring.datasource.")
                || name.equals("demo.instance-id")
                || (name.matches("demo\\..+\\..+") && !name.startsWith("demo." + setup + ".")));
    all.putAll(DemoProcess.SETTINGS);
    all.putAll(settings(setup, plan));
    all.put("demo.topic", TOPIC);
    all.put("spring.kafka.consumer.group-id", TOPIC);
    all.put("java", String.join(" ", DemoProcess.JVM_OPTIONS));
    return all;
  }

  /**
   * Kills as often as asked, then waits until every event is finished.
   *
   * @throws Exception also if an app dies by itself
   */
  public Outcome run(int count) throws Exception {
    var kills = plan.kills(count);
    System.out.printf(
        "RANDOM KILLS: starting %d of %s with seed %d, which decides traffic, failures and kill times, but not how the apps interleave%n",
        count, setup, plan.seed());
    var start = Instant.now();
    admin.createTopics(List.of(new NewTopic(TOPIC, PARTITIONS, (short) 1))).all().get();

    var apps = new App[] {launch(), launch()};
    traffic = producer.submit(this::sendUntilStopped);
    awaitBothWork(apps[0], apps[1]);
    for (var kill : kills) {
      Thread.sleep(kill.after());
      kill(apps[kill.app()]);
      apps[kill.app()] = launch();
      awaitBothWork(apps[kill.app()], apps[1 - kill.app()]);
    }
    jdbc.update("update failures set active = false");
    sending = false;
    var arrivals = traffic.get(2, TimeUnit.MINUTES);
    var finished = true;
    try {
      awaitWhileAlive(
          Duration.ofMinutes(5), () -> progressIsAtTheEnd() && count("orka.held_key") == 0);
    } catch (TimeoutException e) {
      finished = false;
    }
    for (var app : apps) {
      kill(app);
    }

    var runs = RunHistory.runs(jdbc);
    var history =
        setup.equals(ORKA)
            ? KillHistory.judge(arrivals, runs, RunHistory.claims(jdbc))
            : KillHistory.judgeWithoutClaims(arrivals, runs);
    var seconds = Duration.between(start, Instant.now()).toSeconds();
    System.out.printf(
        "RANDOM KILLS: %d with seed %d, took %d s: %s%n", count, plan.seed(), seconds, history);
    Files.write(
        folder.resolve("violations.txt"),
        history.report().violations().stream().map(Violation::toString).toList());
    return new Outcome(
        finished,
        arrivals.size(),
        history.count(G1_NO_LOSS),
        history.count(G2_ORDER_PER_KEY),
        history.count(G5_REPEATS_IN_ORDER),
        history.report().repeats(),
        setup.equals(ORKA) ? history.report().excluded() : null,
        count("ledger"),
        seconds,
        RunHistory.deaths(jdbc).stream()
            .limit(count)
            .map(death -> Kill.of(death, runs, TOPIC, PARTITIONS))
            .toList());
  }

  /** Saves the history, however the run ended. The events sent are in a file already. */
  @Override
  public void close() throws IOException {
    started.forEach(app -> app.process().destroyForcibly());
    producer.shutdownNow();
    producer.close();
    admin.close();
    RunHistory.save(jdbc, folder);
  }

  private App launch() throws Exception {
    var name = "app-" + (started.size() + 1);
    jdbc.update("insert into apps (name) values (?)", name);
    var process =
        DemoProcess.start(
            KillableApp.class,
            folder.resolve(name + ".log"),
            kafka,
            postgres,
            postgres.getJdbcUrl(),
            TOPIC,
            Stream.concat(
                    Stream.of(
                        "-Dtest.pid=" + ProcessHandle.current().pid(),
                        "--demo.instance-id=" + name,
                        "--spring.datasource.hikari.data-source-properties.ApplicationName="
                            + name),
                    settings(setup, plan).entrySet().stream().map(setting -> "--" + setting))
                .toArray(String[]::new));
    var app = new App(name, process);
    started.add(app);
    return app;
  }

  /** 137 is SIGKILL, so an app that had already died by itself ends the run. */
  private void kill(App app) throws Exception {
    if (!app.process().destroyForcibly().waitFor(10, TimeUnit.SECONDS)
        || app.process().exitValue() != 137) {
      throw new IllegalStateException(app.name() + " was not killed, or had died by itself");
    }
    jdbc.update(
        "update apps set died = nextval('step'), death_time = clock_timestamp() where name = ?",
        app.name());
  }

  /**
   * Waits until the newest app has handled an event as an owner, and the other one an event after
   * that. Kafka gives the newest app partitions only once every living app has rejoined the group,
   * so both own partitions then.
   */
  private void awaitBothWork(App newest, App other) throws Exception {
    awaitWhileAlive(
        Duration.ofMinutes(3),
        () ->
            jdbc.queryForObject(
                """
                select exists (
                  select from runs where app = ? and topic = ? and not worker
                    and finished is not null and started > (
                      select min(finished) from runs where app = ? and topic = ? and not worker))
                """,
                Boolean.class,
                other.name(),
                TOPIC,
                newest.name(),
                TOPIC));
  }

  /** Fails at once if an app dies by itself or the traffic ends too early. */
  private void awaitWhileAlive(Duration limit, Callable<Boolean> condition) throws Exception {
    var end = Instant.now().plus(limit);
    while (!condition.call()) {
      if (sending && traffic.isDone()) {
        throw new IllegalStateException(
            "The traffic ended early after " + traffic.get().size() + " events");
      }
      if (started.stream().filter(app -> app.process().isAlive()).count() != 2) {
        throw new IllegalStateException("An app died by itself");
      }
      if (Instant.now().isAfter(end)) {
        throw new TimeoutException("Not within " + limit);
      }
      Thread.sleep(100);
    }
  }

  /** Sends on schedule from this process, and returns the events once Kafka has them all. */
  private List<Event> sendUntilStopped() throws IOException, InterruptedException {
    var producers =
        new DefaultKafkaProducerFactory<String, PaymentEvent>(
            Map.of("bootstrap.servers", kafka.getBootstrapServers()),
            new StringSerializer(),
            new JacksonJsonSerializer<>());
    try (var log = Files.newBufferedWriter(folder.resolve("sent.txt"))) {
      var generator = new TrafficGenerator(new KafkaTemplate<>(producers), TOPIC);
      var sent = new ArrayList<Event>();
      var sends = new ArrayList<CompletableFuture<?>>();
      var events = plan.traffic().stream().iterator();
      var start = Instant.now();
      while (sending) {
        var scheduled = plan.traffic().timeOf(sent.size(), start);
        Thread.sleep(Duration.between(Instant.now(), scheduled));
        var event = events.next();
        sends.add(generator.send(event, scheduled));
        sent.add(new Event(event.customer(), event.sequenceNumber()));
        log.write(sent.getLast() + "\n");
      }
      CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).join();
      return sent;
    } finally {
      producers.destroy();
    }
  }

  /**
   * Whether the groups are done with every event in every topic. Retry topics have a group each. An
   * event is in the next topic before progress moves past it, so progress must be read first.
   */
  private boolean progressIsAtTheEnd() throws Exception {
    var groups =
        admin.listGroups().all().get().stream()
            .collect(
                Collectors.toMap(
                    group -> group.groupId(), group -> new ListConsumerGroupOffsetsSpec()));
    var progress = new HashMap<TopicPartition, OffsetAndMetadata>();
    admin.listConsumerGroupOffsets(groups).all().get().values().forEach(progress::putAll);
    var topics = admin.describeTopics(admin.listTopics().names().get()).allTopicNames().get();
    var ends =
        admin.listOffsets(
            topics.values().stream()
                .flatMap(topic ->
                    topic.partitions().stream()
                        .map(partition -> new TopicPartition(topic.name(), partition.partition())))
                .collect(
                    Collectors.toMap(partition -> partition, partition -> OffsetSpec.latest())));
    for (var end : ends.all().get().entrySet()) {
      var saved = progress.get(end.getKey());
      if (end.getValue().offset() > 0
          && (saved == null || saved.offset() != end.getValue().offset())) {
        return false;
      }
    }
    return true;
  }

  private int count(String table) {
    return jdbc.queryForObject("select count(*) from " + table, Integer.class);
  }
}
