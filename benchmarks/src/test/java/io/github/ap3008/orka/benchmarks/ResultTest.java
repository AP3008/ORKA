package io.github.ap3008.orka.benchmarks;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import io.github.ap3008.orka.demo.HandlerRun;
import io.github.ap3008.orka.demo.PaymentEvent;
import java.math.BigDecimal;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.context.annotation.Configuration;

/** The result files. The machine, commit and versions in them are the real ones. */
class ResultTest {

  private static final Instant START = Instant.parse("2026-01-01T10:20:30.123Z");
  private static final Commit COMMIT = new Commit("0000000", false);
  private static final Settings SMOKE = Settings.of("smoke");

  /** Every field that a result must have, whatever the code thinks. */
  private static final List<String> COMMON_FIELDS =
      List.of(
          "/size",
          "/setup",
          "/startTime",
          "/commit/id",
          "/commit/uncommittedChanges",
          "/machine/cpu",
          "/machine/cores",
          "/machine/memoryBytes",
          "/machine/os",
          "/machine/architecture",
          "/machine/maxHeapBytes",
          "/machine/garbageCollectors/0",
          "/versions/java",
          "/versions/springBoot",
          "/versions/springKafka",
          "/versions/kafkaBroker",
          "/versions/kafkaClients",
          "/versions/postgres",
          "/versions/orka",
          "/settings/customers",
          "/settings/partitions",
          "/settings/consumerThreads",
          "/settings/connectionPool",
          "/settings/eventsPerSecond",
          "/settings/warmUpSeconds",
          "/settings/measuredSeconds",
          "/settings/failingCustomers",
          "/settings/failureStartSeconds",
          "/settings/failureSeconds",
          "/settings/failureDelaySeconds",
          "/settings/drainLimitSeconds",
          "/settings/seed",
          "/application/demo.setup",
          "/application/demo.partitions",
          "/application/spring.kafka.listener.concurrency",
          "/application/spring.datasource.hikari.maximum-pool-size",
          "/postgres/fsync");

  private static final List<String> OUTCOME_FIELDS =
      Stream.concat(
              Stream.of(
                  "/generatorBehindMicros/p50",
                  "/generatorBehindMicros/p99",
                  "/generatorBehindMicros/maximum",
                  "/generatorBehindMicros/histogram",
                  "/failedSends",
                  "/gaveUp"),
              Stream.concat(
                  Stream.of("/warmUp", "/healthy/counts", "/failing/counts")
                      .flatMap(counts ->
                          Stream.of(
                                  "/sent",
                                  "/handled",
                                  "/dropped",
                                  "/unfinished",
                                  "/repeats",
                                  "/outOfOrder",
                                  "/failedRuns")
                              .map(field -> counts + field)),
                  Stream.of("/healthy", "/failing")
                      .flatMap(group ->
                          Stream.of("/p50", "/p99", "/maximum", "/histogram")
                              .map(field -> group + "/delayMicros" + field))))
          .toList();

  @TempDir private Path folder;

  @Test
  void fileOfARunHasEveryField() throws Exception {
    var file = result(Setup.E, SMOKE, outcome(), null).write(folder);

    assertEquals("2026-01-01T10-20-30.123Z-smoke-E.json", file.getFileName().toString());
    assertHasFields(file, COMMON_FIELDS);
    assertHasFields(file, OUTCOME_FIELDS.stream().map(field -> "/outcome" + field).toList());
  }

  @Test
  void fileOfASearchHasEveryFieldOfEveryStep() throws Exception {
    var step = new MaximumSearch.Step(500, true, outcome());
    var maximum = new MaximumSearch.Maximum(500, List.of(step));

    var file = result(Setup.A, SMOKE, null, maximum).write(folder);

    assertHasFields(file, COMMON_FIELDS);
    assertHasFields(file, List.of("/maximum/eventsPerSecond", "/maximum/steps/0/eventsPerSecond"));
    assertHasFields(file, List.of("/maximum/steps/0/sustained"));
    assertHasFields(
        file, OUTCOME_FIELDS.stream().map(field -> "/maximum/steps/0/outcome" + field).toList());
  }

  /**
   * Reads the settings the way a run does, from an app that has the demo's own file but no
   * listeners. The listeners have no other source for them.
   */
  @ParameterizedTest
  @MethodSource
  void fileOfEachSetupHasItsRetrySettings(Setup setup, Map<String, String> expected)
      throws Exception {
    Map<String, String> application;
    var arguments = Runner.applicationSettings(setup, SMOKE);
    try (var app = Runner.start(Empty.class, new Measurement(Set.of()), Map.of(), arguments)) {
      application = Runner.settingsOf(app, setup, Set.of());
    }

    var file = result(COMMIT, setup, SMOKE, application, outcome(), null).write(folder);

    var json = Result.JSON.readTree(file);
    assertEquals("OFF", json.at("/application/logging.level.root").asString());
    assertEquals(setup.toString(), json.at("/setup").asString());
    assertEquals(setup, Result.JSON.readValue(file, Result.class).setup());
    var retrySettings = new TreeMap<String, String>();
    for (var setting : json.at("/application").properties()) {
      if (setting.getKey().matches("demo\\.[^.]+\\..+|SeekUtils.*")) {
        retrySettings.put(setting.getKey(), setting.getValue().asString());
      }
    }
    assertEquals(expected, retrySettings);
  }

  static Stream<Arguments> fileOfEachSetupHasItsRetrySettings() {
    return Stream.of(
        arguments(Setup.A, Map.of()),
        arguments(Setup.B_GROWING, blockingRetry("2")),
        arguments(Setup.B_FIXED, blockingRetry("1")),
        arguments(
            Setup.C,
            Map.of("SeekUtils.DEFAULT_BACK_OFF", "FixedBackOff[interval=0, maxAttempts=9]")),
        arguments(
            Setup.D,
            Map.of(
                "demo.retry-topic.attempts", "8",
                "demo.retry-topic.delay", "1000",
                "demo.retry-topic.multiplier", "2",
                "demo.retry-topic.max-delay", "60000")),
        arguments(Setup.E, Map.of()));
  }

  private static Map<String, String> blockingRetry(String multiplier) {
    return Map.of(
        "demo.blocking-retry.max-retries", "" + Long.MAX_VALUE,
        "demo.blocking-retry.delay", "1000",
        "demo.blocking-retry.multiplier", multiplier,
        "demo.blocking-retry.max-delay", "60000",
        "demo.blocking-retry.every-exception", "true");
  }

  @Configuration(proxyBeanMethods = false)
  static class Empty {}

  /** The files will be public. */
  @Test
  void fileNamesNoFolderOfThisMachine() throws Exception {
    var text = Files.readString(result(Setup.E, SMOKE, outcome(), null).write(folder));

    assertFalse(text.contains(System.getProperty("user.home")));
    assertFalse(text.contains(folder.toString()));
  }

  @Test
  void neverOverwritesAFile() throws Exception {
    var result = result(Setup.E, SMOKE, outcome(), null);
    result.write(folder);

    assertThrows(FileAlreadyExistsException.class, () -> result.write(folder));
  }

  @Test
  void comparisonRunsUseHalfOfTheMaximumAndRecordWhereItIsFrom() throws Exception {
    var file = search(Setup.A, SMOKE);

    var half = HalfOfMaximum.read(file, COMMIT, Machine.current(), SMOKE);

    assertEquals(new HalfOfMaximum(file.getFileName().toString(), 501, 250), half);
  }

  @Test
  void refusesAMaximumThatWasFoundUnderOtherConditions() throws Exception {
    var machine = Machine.current();
    var ofE = search(Setup.E, SMOKE);
    var ofA = search(Setup.A, SMOKE);
    var otherCommit = new Commit("1111111", false);
    var uncommitted = new Commit(COMMIT.id(), true);
    var otherMachine =
        new Machine("other", 1, 1, machine.os(), machine.architecture(), 1, List.of());
    var otherPartitions = SMOKE.with(Map.of("partitions", "4"));

    assertAll(
        () -> assertRefused(ofE, COMMIT, machine, SMOKE),
        () -> assertRefused(ofA, otherCommit, machine, SMOKE),
        () -> assertRefused(ofA, COMMIT, otherMachine, SMOKE),
        () -> assertRefused(ofA, uncommitted, machine, SMOKE),
        () -> assertRefused(ofA, COMMIT, machine, otherPartitions));
  }

  private static void assertRefused(Path file, Commit commit, Machine machine, Settings settings) {
    assertThrows(
        IllegalArgumentException.class, () -> HalfOfMaximum.read(file, commit, machine, settings));
  }

  private Path search(Setup setup, Settings settings) throws Exception {
    var application = Runner.applicationSettings(setup, settings);
    return result(
            COMMIT, setup, settings, application, null, new MaximumSearch.Maximum(501, List.of()))
        .write(folder);
  }

  private static Result result(
      Setup setup, Settings settings, Outcome outcome, MaximumSearch.Maximum maximum)
      throws Exception {
    var application = Runner.applicationSettings(setup, settings);
    return result(Commit.current(), setup, settings, application, outcome, maximum);
  }

  private static Result result(
      Commit commit,
      Setup setup,
      Settings settings,
      Map<String, String> application,
      Outcome outcome,
      MaximumSearch.Maximum maximum)
      throws Exception {
    return new Result(
        "smoke",
        setup,
        START,
        commit,
        Machine.current(),
        Versions.current("apache/kafka:0", "0"),
        settings,
        null,
        application,
        Map.of("fsync", "on"),
        outcome,
        maximum,
        null);
  }

  private static Outcome outcome() {
    var measurement = new Measurement(Set.of("sam"));
    measurement.measureFrom(START);
    for (var customer : List.of("sam", "priya")) {
      var event = new PaymentEvent(new UUID(0, 1), customer, BigDecimal.TEN, 1);
      measurement.sent(event, START, START);
      var finish = START.plusMillis(5);
      measurement.add(
          new HandlerRun(customer, 1, "payments", 0, 0, "test", START, finish, finish, true));
    }
    return measurement.outcome(false);
  }

  private static void assertHasFields(Path file, List<String> fields) {
    var json = Result.JSON.readTree(file);
    assertAll(
        fields.stream()
            .map(field ->
                () -> {
                  var value = json.at(field);
                  assertTrue(value.isValueNode() && !value.isNull(), field);
                  assertFalse(value.asString().isBlank(), field);
                }));
  }
}
