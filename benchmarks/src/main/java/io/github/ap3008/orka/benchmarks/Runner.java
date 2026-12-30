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
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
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
      Outcome outcome) {}

  private Runner() {}

  static Run run(Setup setup, Settings settings) throws Exception {
    try (var kafka = new KafkaContainer(KAFKA_IMAGE);
        var postgres = withDurableWrites(new PostgreSQLContainer(POSTGRES_IMAGE))) {
      Startables.deepStart(kafka, postgres).join();
      var connections =
          Map.of(
              "spring.kafka.bootstrap-servers", kafka.getBootstrapServers(),
              "spring.datasource.url", postgres.getJdbcUrl(),
              "spring.datasource.username", postgres.getUsername(),
              "spring.datasource.password", postgres.getPassword());
      var measurement = new Measurement(Set.copyOf(settings.namesOfFailingCustomers()));
      try (var app = start(measurement, connections, applicationSettings(setup, settings))) {
        var outcome = measure(app, measurement, settings);
        return new Run(
            Versions.current(KAFKA_IMAGE, postgresSetting(postgres, "server_version")),
            settingsOf(app, connections.keySet()),
            postgresSettings(postgres),
            outcome);
      }
    }
  }

  /** Testcontainers turns {@code fsync} off, which would make every write look too cheap. */
  private static PostgreSQLContainer withDurableWrites(PostgreSQLContainer postgres) {
    postgres.setCommand("postgres");
    return postgres;
  }

  /** What the runner sets in the demo app. Only {@code demo.setup} differs between the setups. */
  static Map<String, String> applicationSettings(Setup setup, Settings settings) {
    return Map.of(
        "demo.setup", setup.demoSetup,
        "demo.partitions", "" + settings.partitions(),
        "demo.instance-id", "benchmark",
        "spring.kafka.listener.concurrency", "" + settings.consumerThreads(),
        "spring.datasource.hikari.maximum-pool-size", "" + settings.connectionPool());
  }

  /**
   * Starts the demo app without this shell's environment variables, which could change a setting
   * without a trace in the result.
   */
  private static ConfigurableApplicationContext start(
      Measurement measurement, Map<String, String> connections, Map<String, String> settings) {
    var arguments =
        Stream.of(connections, settings)
            .flatMap(map -> map.entrySet().stream())
            .map(entry -> "--" + entry.getKey() + "=" + entry.getValue())
            .toArray(String[]::new);
    return new SpringApplicationBuilder(DemoApplication.class)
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
      ConfigurableApplicationContext app, Measurement measurement, Settings settings)
      throws InterruptedException {
    var listeners = app.getBean(KafkaListenerEndpointRegistry.class);
    if (!await(START_LIMIT, () -> haveAllPartitions(listeners, settings.partitions()))) {
      throw new IllegalStateException("The listeners didn't get their partitions.");
    }

    var start = Instant.now();
    var measuredFrom = start.plus(settings.warmUp());
    var failureStart = measuredFrom.plusSeconds(settings.failureStartSeconds());
    measurement.measureFrom(measuredFrom);
    for (var customer : settings.namesOfFailingCustomers()) {
      app.getBean(Failures.class)
          .add(
              customer,
              failureStart,
              failureStart.plusSeconds(settings.failureSeconds()),
              Duration.ofSeconds(settings.failureDelaySeconds()));
    }
    Schedule.send(
        new Traffic(
            settings.customers(), settings.eventsPerSecond(), settings.traffic(), settings.seed()),
        start,
        InstantSource.system(),
        Thread::sleep,
        measurement,
        app.getBean(TrafficGenerator.class)::send);

    var finished =
        await(
            Duration.ofSeconds(settings.drainLimitSeconds()), () -> measurement.unfinished() == 0);
    return measurement.outcome(!finished);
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
   * sets. Leaves out the connections, which belong to this machine.
   */
  private static Map<String, String> settingsOf(
      ConfigurableApplicationContext app, Set<String> connections) {
    var environment = app.getEnvironment();
    var settings = new TreeMap<String, String>();
    for (var source : environment.getPropertySources()) {
      if (source instanceof EnumerablePropertySource<?> properties) {
        for (var name : properties.getPropertyNames()) {
          if (name.matches("(demo|spring|orka)\\..*")
              && !connections.contains(name)
              && !name.equals("spring.application.pid")) {
            settings.put(name, environment.getProperty(name));
          }
        }
      }
    }
    return settings;
  }

  private static Map<String, String> postgresSettings(PostgreSQLContainer postgres)
      throws SQLException {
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
