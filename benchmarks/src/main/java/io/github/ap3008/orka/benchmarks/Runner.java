package io.github.ap3008.orka.benchmarks;

import io.github.ap3008.orka.demo.DemoApplication;
import io.github.ap3008.orka.demo.Failures;
import io.github.ap3008.orka.demo.RunLog;
import io.github.ap3008.orka.demo.Traffic;
import io.github.ap3008.orka.demo.TrafficGenerator;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.SeekUtils;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Runs one setup under one load, with a new Kafka, a new PostgreSQL and a new demo app. The
 * generator and the app share this process.
 */
final class Runner {

  private static final String KAFKA_IMAGE = "apache/kafka:4.4.0";
  private static final String POSTGRES_IMAGE = "postgres:18";
  private static final Duration START_LIMIT = Duration.ofMinutes(2);

  record Run(
      Versions versions,
      Map<String, String> application,
      Map<String, String> postgres,
      Outcome outcome,
      List<EventCost> eventCosts) {}

  private Runner() {}

  interface Work<T> {
    T run(KafkaContainer kafka, PostgreSQLContainer postgres, Map<String, String> connections)
        throws Exception;
  }

  /** A container that fails to start gets two more chances, before anything is measured. */
  static <T> T withContainers(Work<T> work) throws Exception {
    try (var kafka = new KafkaContainer(KAFKA_IMAGE);
        var postgres = withDurableWrites(new PostgreSQLContainer(POSTGRES_IMAGE))) {
      kafka.withStartupAttempts(3);
      postgres.withStartupAttempts(3);
      Startables.deepStart(kafka, postgres).join();
      return work.run(
          kafka,
          postgres,
          Map.of(
              "spring.kafka.bootstrap-servers", kafka.getBootstrapServers(),
              "spring.datasource.url", postgres.getJdbcUrl(),
              "spring.datasource.username", postgres.getUsername(),
              "spring.datasource.password", postgres.getPassword()));
    }
  }

  /** Measures what one event costs its consumer thread, instead of a load. */
  static Run eventCosts(Settings settings, int rounds) throws Exception {
    return withContainers((kafka, postgres, connections) -> {
      var costs = EventCost.run(connections, settings, rounds);
      return new Run(
          versions(postgres),
          costs.application(),
          postgresSettings(postgres),
          null,
          costs.events());
    });
  }

  /** In {@link Mode#CATCH_UP}, the listeners start only once Kafka has every event. */
  static Run run(Setup setup, Settings settings, Mode mode) throws Exception {
    if (settings.failUntilHeld() > 0 && setup != Setup.E) {
      throw new IllegalArgumentException("Only E holds events, so failUntilHeld needs it.");
    }
    return withContainers((kafka, postgres, connections) -> {
      var samples = setup == Setup.E || mode.comparesCost() ? new HoldSamples() : null;
      var measurement = new Measurement(Set.copyOf(settings.namesOfFailingCustomers()), samples);
      var arguments = applicationSettings(setup, settings);
      if (mode == Mode.CATCH_UP) {
        arguments.put("spring.kafka.listener.auto-startup", "false");
      }
      try (var app = start(DemoApplication.class, measurement, connections, arguments)) {
        var outcome = measure(app, setup, measurement, settings, samples, mode);
        return new Run(
            versions(postgres),
            settingsOf(app, setup, connections.keySet()),
            postgresSettings(postgres),
            outcome,
            null);
      }
    });
  }

  /** Testcontainers turns {@code fsync} off, which would make every write look too cheap. */
  private static PostgreSQLContainer withDurableWrites(PostgreSQLContainer postgres) {
    postgres.setCommand("postgres");
    return postgres;
  }

  /**
   * What the runner sets in the demo app. Only {@code demo.setup} and the setup's own retry
   * settings differ between the setups. The demo's own file has the rest of those.
   */
  static Map<String, String> applicationSettings(Setup setup, Settings settings) {
    var application = new TreeMap<String, String>();
    application.put("logging.level.root", "OFF");
    application.put("demo.setup", setup.demoSetup);
    application.put("demo.partitions", "" + settings.partitions());
    application.put("demo.instance-id", "benchmark");
    application.put("spring.kafka.listener.concurrency", "" + settings.consumerThreads());
    application.put("spring.datasource.hikari.maximum-pool-size", "" + settings.connectionPool());
    if (setup == Setup.B_GROWING) {
      application.put("demo.blocking-retry.multiplier", "2");
    }
    if (settings.failUntilHeld() > 0) {
      application.put("demo.orka.max-held-per-partition", "50000");
    }
    if (setup == Setup.D) {
      application.put(
          "demo.retry-topic.attempts", "" + attemptsToOutlast(settings.failureSeconds()));
    }
    return application;
  }

  /** The waits of 8 attempts add up to 123 seconds, and every further attempt adds 60. */
  private static int attemptsToOutlast(int failureSeconds) {
    return 8 + Math.max(0, Math.ceilDiv(failureSeconds - 123, 60));
  }

  /**
   * Starts an app, which is the demo app except in a test, without this shell's environment
   * variables, which could change a setting without a trace in the result.
   */
  static ConfigurableApplicationContext start(
      Class<?> application,
      Measurement measurement,
      Map<String, String> connections,
      Map<String, String> settings) {
    var arguments =
        Stream.of(connections, settings)
            .flatMap(map -> map.entrySet().stream())
            .map(entry -> "--" + entry.getKey() + "=" + entry.getValue())
            .toArray(String[]::new);
    return new SpringApplicationBuilder(application)
        .initializers(context -> {
          context.getEnvironment().getPropertySources().remove("systemEnvironment");
          ((GenericApplicationContext) context)
              .registerBean(
                  "measurement",
                  RunLog.class,
                  () -> measurement,
                  definition -> definition.setPrimary(true));
        })
        .run(arguments);
  }

  private static Outcome measure(
      ConfigurableApplicationContext app,
      Setup setup,
      Measurement measurement,
      Settings settings,
      HoldSamples samples,
      Mode mode)
      throws Exception {
    var listeners = app.getBean(KafkaListenerEndpointRegistry.class);
    var catchUp = mode == Mode.CATCH_UP;
    if (!catchUp
        && !await(START_LIMIT, () -> haveAllPartitions(listeners, settings.partitions()))) {
      throw new IllegalStateException("The listeners didn't get their partitions.");
    }

    if (samples != null && !mode.comparesCost()) {
      samples.watch(FallbackLog.listen());
    }
    Recovery recovery = null;
    ScheduledFuture<?> looking = null;
    var meter = new Usage.Meter();
    try (var timer = Executors.newSingleThreadScheduledExecutor();
        var admin = Admin.create(app.getBean(KafkaAdmin.class).getConfigurationProperties())) {
      var topic = app.getEnvironment().getRequiredProperty("demo.topic");
      var sampling =
          samples == null || mode.comparesCost()
              ? null
              : timer.scheduleWithFixedDelay(
                  () -> samples.sample(app.getBean(DataSource.class)), 0, 2, TimeUnit.SECONDS);
      if (catchUp) {
        fill(settings.traffic(), measurement, app.getBean(TrafficGenerator.class));
        var waiting =
            ends(admin, topic, settings.partitions()).entrySet().stream()
                .collect(Collectors.toMap(end -> end.getKey().partition(), Map.Entry::getValue));
        measurement.catchUpOn(new Backlog(waiting, settings));
        listeners.start();
        meter.start();
      } else {
        if (mode == Mode.STEADY) {
          var unused = timer.schedule(meter::start, settings.warmUpSeconds(), TimeUnit.SECONDS);
        }
        var start = Instant.now();
        var measuredFrom = start.plus(settings.warmUp());
        var failureStart = measuredFrom.plusSeconds(settings.failureStartSeconds());
        measurement.measureFrom(measuredFrom);
        var failures = app.getBean(Failures.class);
        var failureEnd =
            settings.failUntilHeld() > 0
                ? Instant.MAX
                : failureStart.plusSeconds(settings.failureSeconds());
        for (var customer : settings.namesOfFailingCustomers()) {
          failures.add(
              customer,
              failureStart,
              failureEnd,
              Duration.ofSeconds(settings.failureDelaySeconds()));
        }
        if (settings.failUntilHeld() > 0) {
          recovery =
              new Recovery(
                  settings.failUntilHeld(),
                  failureStart,
                  start.plus(settings.traffic().duration()),
                  InstantSource.system(),
                  Recovery.in(app.getBean(DataSource.class)),
                  () -> settings.namesOfFailingCustomers().forEach(failures::end));
          samples.watch(recovery);
          looking = timer.scheduleWithFixedDelay(recovery::look, 0, 20, TimeUnit.MILLISECONDS);
        }
        Schedule.send(
            settings.traffic(),
            start,
            InstantSource.system(),
            Thread::sleep,
            measurement,
            app.getBean(TrafficGenerator.class)::send);
      }
      if (recovery != null && !recovery.started()) {
        throw new IllegalStateException("The traffic ended before enough events were held.");
      }
      var recovering = recovery;

      var drainLimit = Duration.ofSeconds(settings.drainLimitSeconds());
      var group = app.getEnvironment().getRequiredProperty("spring.kafka.consumer.group-id");
      var finished =
          await(
              drainLimit,
              () ->
                  (measurement.unfinished() == 0 && (recovering == null || recovering.cleared()))
                      || (!catchUp
                          && setup.waitsInPartition
                          && progress(admin, group) == measurement.sent()));
      var usage = mode.comparesCost() ? meter.stop(measurement.handled()) : null;
      if (setup != Setup.E) return measurement.outcome(!finished, null, usage);
      timer.shutdown();
      if (!timer.awaitTermination(30, TimeUnit.SECONDS))
        throw new IllegalStateException("Hold sampling timed out.");
      if (sampling != null && sampling.state() == Future.State.FAILED)
        throw new IllegalStateException("Hold sampling failed.", sampling.exceptionNow());
      if (looking != null && looking.state() == Future.State.FAILED)
        throw new IllegalStateException("Watching the recovery failed.", looking.exceptionNow());
      int limit = HoldSamples.limit(app);
      if (finished)
        return measurement.outcome(
            false, samples.reconcile(limit, Map.of(), Map.of(), Map.of(), 0), usage);

      app.stop();
      var ends = ends(admin, topic, settings.partitions());
      var progress =
          admin
              .listConsumerGroupOffsets(group)
              .partitionsToOffsetAndMetadata()
              .get()
              .entrySet()
              .stream()
              .collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().offset()));
      var held = HoldSamples.held(app.getBean(DataSource.class));
      synchronized (measurement) {
        return measurement.outcome(
            true, samples.reconcile(limit, progress, ends, held, measurement.unfinished()), usage);
      }
    }
  }

  /** Sends every event at once and returns when Kafka has them, so the generator is idle after. */
  private static void fill(Traffic traffic, Measurement measurement, TrafficGenerator generator)
      throws InterruptedException {
    measurement.measureFrom(Instant.MIN);
    var acknowledged = new AtomicLong();
    traffic.stream()
        .forEach(event -> {
          var now = Instant.now();
          measurement.sent(event, now, now);
          var unused =
              generator
                  .send(event, now)
                  .whenComplete((result, failure) -> {
                    if (failure == null) acknowledged.incrementAndGet();
                  });
        });
    if (!await(START_LIMIT, () -> acknowledged.get() == measurement.sent())) {
      throw new IllegalStateException("Kafka doesn't have the whole backlog.");
    }
  }

  private static Map<TopicPartition, Long> ends(Admin admin, String topic, int partitions)
      throws Exception {
    var request =
        IntStream.range(0, partitions)
            .boxed()
            .collect(
                Collectors.toMap(
                    partition -> new TopicPartition(topic, partition),
                    partition -> OffsetSpec.latest()));
    return admin.listOffsets(request).all().get().entrySet().stream()
        .collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().offset()));
  }

  /**
   * How many events the group is done with. Spring moves progress past an event only after its last
   * run, so once this is as many as were sent, no event is still to run. An event that never
   * reached Kafka isn't in it, so then the runner waits until it gives up.
   */
  private static long progress(Admin admin, String group) {
    return admin
        .listConsumerGroupOffsets(group)
        .partitionsToOffsetAndMetadata()
        .toCompletionStage()
        .toCompletableFuture()
        .join()
        .values()
        .stream()
        .mapToLong(OffsetAndMetadata::offset)
        .sum();
  }

  private static boolean haveAllPartitions(KafkaListenerEndpointRegistry listeners, int count) {
    return listeners.getListenerContainers().stream()
        .allMatch(listener -> listener.getAssignedPartitions().size() == count);
  }

  private static boolean await(Duration limit, BooleanSupplier condition)
      throws InterruptedException {
    var end = System.nanoTime() + limit.toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() - end > 0) {
        return false;
      }
      Thread.sleep(100);
    }
    return true;
  }

  /**
   * The values that the app really uses, for everything that the runner or the demo's own file
   * sets. Leaves out the connections, which belong to this machine, and the retry settings of other
   * setups. C sets nothing, so its entry is the constant that Spring's default error handler uses.
   */
  static Map<String, String> settingsOf(
      ConfigurableApplicationContext app, Setup setup, Set<String> connections) {
    var environment = app.getEnvironment();
    var settings = new TreeMap<String, String>();
    if (setup == Setup.C) {
      settings.put("SeekUtils.DEFAULT_BACK_OFF", SeekUtils.DEFAULT_BACK_OFF.toString());
    }
    var names = "demo\\.([^.]+|%s\\..+)|(spring|orka)\\..+".formatted(setup.demoSetup);
    for (var source : environment.getPropertySources()) {
      if (source instanceof EnumerablePropertySource<?> properties) {
        for (var name : properties.getPropertyNames()) {
          if ((name.matches(names) || name.equals("logging.level.root"))
              && !connections.contains(name)
              && !name.equals("spring.application.pid")) {
            settings.put(name, environment.getProperty(name));
          }
        }
      }
    }
    return settings;
  }

  static Versions versions(PostgreSQLContainer postgres) throws SQLException {
    return Versions.current(KAFKA_IMAGE, postgresSetting(postgres, "server_version"));
  }

  static Map<String, String> postgresSettings(PostgreSQLContainer postgres) throws SQLException {
    var settings = new TreeMap<String, String>();
    for (var name :
        new String[] {
          "fsync", "full_page_writes", "synchronous_commit", "shared_buffers", "max_connections"
        }) {
      settings.put(name, postgresSetting(postgres, name));
    }
    return settings;
  }

  private static String postgresSetting(PostgreSQLContainer postgres, String name)
      throws SQLException {
    try (var connection = postgres.createConnection("");
        var statement = connection.prepareStatement("select current_setting(?)")) {
      statement.setString(1, name);
      try (var row = statement.executeQuery()) {
        row.next();
        return row.getString(1);
      }
    }
  }
}
