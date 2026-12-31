package io.github.ap3008.orka.demo;

import static io.github.ap3008.orka.demo.CrashApp.Moment.*;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

import io.github.ap3008.orka.core.testing.OrderChecker;
import io.github.ap3008.orka.core.testing.OrderChecker.Event;
import io.github.ap3008.orka.core.testing.OrderChecker.Run;
import io.github.ap3008.orka.demo.CrashApp.Moment;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.extension.TestExecutionExceptionHandler;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.opentest4j.AssertionFailedError;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Kills the demo at a known point and checks progress, holds and handler order across restart. */
@Execution(ExecutionMode.CONCURRENT)
class CrashTest {
  private static final KafkaContainer kafka =
      new Containers().kafka().withEnv("KAFKA_LOG_MESSAGE_TIMESTAMP_TYPE", "LogAppendTime");
  private static final PostgreSQLContainer postgres = new Containers().postgres();
  private static Admin admin;
  @TempDir Path directory;
  private String scenarioName;
  private JdbcTemplate jdbc;

  @RegisterExtension
  final TestExecutionExceptionHandler childOutput =
      (context, failure) -> {
        for (var point : Moment.values()) {
          var file = output(point);
          if (Files.exists(file)) {
            failure.addSuppressed(new AssertionError(Files.readString(file)));
          }
        }
        throw failure;
      };

  @BeforeAll
  static void start() {
    assertEquals(1, CrashApp.EVENTS.indexOf(OnePartitionTraffic.SAM_DEPOSIT));
    kafka.start();
    postgres.start();
    admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
  }

  @AfterAll
  static void close() {
    if (admin != null) admin.close();
    postgres.stop();
    kafka.stop();
  }

  /** G1. Kafka delivers the failed event again when the owner dies before saving progress. */
  @Test
  void g1RunsAgainAfterFailureBeforeProgress() throws Exception {
    crash(BEFORE_PROGRESS);
    assertEquals(0, progress());
    assertEquals(0, count("orka.held_key"));
    assertEquals(0, count("orka.held_event"));
    recover();
    assertEquals(1, count("runs where pos=1 and restarted and not worker and succeeded"));
  }

  /** G1. Progress stops at the failed event so it survives a crash before the hold. */
  @Test
  void g1SavesProgressBeforeHolding() throws Exception {
    crash(AFTER_PROGRESS);
    checkBeforeHold();
    recover();
  }

  private void checkBeforeHold() throws Exception {
    assertEquals(1, progress());
    assertEquals(0, count("orka.held_event"), "already stored at progress save");
    assertEquals(0, count("orka.held_key"));
  }

  /** G5. The progress check catches a hold stored too early with the ADR 0008 safeguard off. */
  @Test
  void g5DetectsHoldBeforeProgress() throws Exception {
    crash(HOLD_FIRST);
    assertHeld();
    var failure = assertThrows(AssertionFailedError.class, this::checkBeforeHold);
    assertTrue(failure.getMessage().startsWith("already stored at progress save"));
  }

  private void assertHeld() {
    assertEquals(1, count("orka.held_key"));
    assertEquals(1, count("orka.held_event where state='HELD' and record_offset=1"));
  }

  /** G5. After the hold commits, only a worker runs the event again. */
  @Test
  void g5OnlyWorkerRunsHeldEventAgain() throws Exception {
    crash(AFTER_HOLD);
    assertEquals(1, progress());
    assertHeld();
    recover();
    assertEquals(0, count("runs where pos=1 and restarted and not worker"));
    assertEquals(1, count("runs where pos=1 and restarted and worker and succeeded"));
  }

  /** G1 and G4. A worker retries the interrupted event once the old lease expires. */
  @Test
  void g1AndG4RetryAfterInterruptedWorkersLeaseExpires() throws Exception {
    crash(DURING_RETRY);
    assertEquals(1, count("runs where pos=1 and worker and finished is null and not succeeded"));
    assertEquals(
        1,
        jdbc.update(
            "update runs set finished=? where finished is null", Timestamp.from(Instant.now())));
    recoverLeasedEvent();
  }

  /** G2 and G5. The successful deposit repeats before the withdrawal runs. */
  @Test
  void g2AndG5RepeatSuccessInOrderBeforeLiftingHold() throws Exception {
    crash(AFTER_RETRY);
    assertEquals(1, count("runs where pos=1 and worker and succeeded"));
    recoverLeasedEvent();
  }

  private void recoverLeasedEvent() throws Exception {
    assertEquals(3, progress());
    assertHeld();
    var expiry =
        jdbc.queryForObject(
            "select lease_until from orka.held_key where lease_until > now()", Timestamp.class);
    recover();
    assertEquals(1, count("runs where pos=1 and restarted and worker and succeeded"));
    var first =
        jdbc.queryForObject(
            "select min(entered) from runs where pos=1 and restarted", Timestamp.class);
    assertFalse(first.before(expiry));
  }

  private void crash(Moment moment) throws Exception {
    scenarioName = "crash_" + moment.name().toLowerCase(java.util.Locale.ROOT);
    database(postgres.getJdbcUrl()).execute("create database " + scenarioName);
    jdbc = database(url());
    jdbc.execute(
        "create table runs(pos bigint, started timestamptz, finished timestamptz, succeeded boolean, worker boolean, restarted boolean, entered timestamptz not null)");
    run(
        moment,
        () ->
            Files.readAllLines(output(moment)).contains("STOP " + moment)
                && ((moment != DURING_RETRY && moment != AFTER_RETRY) || progress() == 3));
    assertEquals(1, count("runs where pos=0 and succeeded and not worker"));
    assertEquals(1, count("runs where pos=1 and not succeeded and not worker"));
    if (moment == DURING_RETRY || moment == AFTER_RETRY) {
      assertEquals(1, count("runs where pos=2 and succeeded and not worker"));
    }
  }

  private String url() {
    return postgres.getJdbcUrl().replace("/" + postgres.getDatabaseName(), "/" + scenarioName);
  }

  private static JdbcTemplate database(String url) {
    return new JdbcTemplate(
        new DriverManagerDataSource(url, postgres.getUsername(), postgres.getPassword()));
  }

  private long progress() throws Exception {
    return admin
        .listConsumerGroupOffsets(scenarioName)
        .partitionsToOffsetAndMetadata()
        .get(10, TimeUnit.SECONDS)
        .get(new TopicPartition(scenarioName, 0))
        .offset();
  }

  private int count(String from) {
    return jdbc.queryForObject("select count(*) from " + from, Integer.class);
  }

  private void recover() throws Exception {
    var arrivals =
        CrashApp.EVENTS.stream().map(e -> new Event(e.customer(), e.sequenceNumber())).toList();
    run(
        RESTART,
        () ->
            count("ledger") == arrivals.size()
                && progress() == arrivals.size()
                && count("orka.held_key") == 0);
    assertEquals(0, count("orka.held_event where state='HELD'"));
    var history =
        jdbc.query(
            "select * from runs order by started",
            (rs, i) ->
                new Run(
                    arrivals.get(rs.getInt("pos")),
                    rs.getTimestamp("started").toInstant(),
                    rs.getTimestamp("finished").toInstant(),
                    rs.getBoolean("succeeded"),
                    false));
    var report = OrderChecker.check(arrivals, history, Map.of(), Set.of());
    System.out.println("CRASH: " + scenarioName + " repeats " + report.repeats());
    assertTrue(
        report.violations().isEmpty(),
        () ->
            report.violations().stream()
                .map(OrderChecker.Violation::guarantee)
                .toList()
                .toString());
  }

  private Path output(Moment moment) {
    return directory.resolve(moment + ".log");
  }

  private void run(Moment moment, Callable<Boolean> reached) throws Exception {
    var output = output(moment);
    var process =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx192m",
                "-XX:ActiveProcessorCount=2",
                "-Dmoment=" + moment,
                "-cp",
                System.getProperty("demo.classpath"),
                CrashApp.class.getName(),
                "--spring.profiles.active=crash",
                "--demo.setup=orka",
                "--demo.partitions=1",
                "--demo.topic=" + scenarioName,
                "--spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers(),
                "--spring.kafka.consumer.group-id=" + scenarioName,
                "--spring.kafka.consumer.properties[session.timeout.ms]=6000",
                "--spring.kafka.consumer.properties[group.protocol]=classic",
                "--spring.kafka.listener.auto-startup=false",
                "--spring.datasource.url=" + url(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword(),
                "--logging.level.org.springframework.kafka.support.LoggingProducerListener=OFF",
                "--logging.level.root=WARN")
            .redirectErrorStream(true)
            .redirectOutput(output.toFile())
            .start();
    try {
      await().atMost(Duration.ofSeconds(100)).failFast(() -> !process.isAlive()).until(reached);
      assertTrue(process.destroyForcibly().waitFor(10, TimeUnit.SECONDS));
      assertEquals(137, process.exitValue());

    } finally {
      process.destroyForcibly();
    }
  }
}
