package io.github.ap3008.orka.spring.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.ap3008.orka.core.testing.TestVersions;
import io.github.ap3008.orka.spring.HeldKey;
import io.github.ap3008.orka.spring.OrderedRetry;
import io.github.ap3008.orka.spring.OrkaOperations;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Timeout(180)
@ExtendWith(OutputCaptureExtension.class)
class MetricsLogPrivacyTest {

  private static final String SECRET = "hiddenCustomerWord";
  private static final Duration TIMEOUT = Duration.ofSeconds(60);
  private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");
  private static final PostgreSQLContainer POSTGRES = TestVersions.postgres();

  private static KafkaProducer<String, String> producer;

  @BeforeAll
  static void startContainers() {
    Startables.deepStart(KAFKA, POSTGRES).join();
    producer =
        new KafkaProducer<>(
            Map.of("bootstrap.servers", KAFKA.getBootstrapServers()),
            new StringSerializer(),
            new StringSerializer());
  }

  @AfterAll
  static void stopContainers() {
    producer.close();
    KAFKA.stop();
    POSTGRES.stop();
  }

  private static String[] settings(String topic) {
    return new String[] {
      "topic=" + topic,
      "spring.datasource.url=" + POSTGRES.getJdbcUrl(),
      "spring.datasource.username=" + POSTGRES.getUsername(),
      "spring.datasource.password=" + POSTGRES.getPassword(),
      "spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
      "spring.kafka.consumer.auto-offset-reset=earliest"
    };
  }

  /** G1. A real listener holds an unreadable event in a JVM without micrometer-core. */
  @Test
  void holdsEventsWithoutMicrometerOnTheClasspath() throws Exception {
    var topic = "t" + UUID.randomUUID();
    producer.send(new ProducerRecord<>(topic, SECRET, SECRET)).get();
    var command =
        new ArrayList<>(
            List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx192m",
                "-XX:ActiveProcessorCount=2",
                "-cp",
                System.getProperty("orka.withoutMicrometer"),
                App.class.getName()));
    command.addAll(List.of(settings(topic)));
    var child = new ProcessBuilder(command).inheritIO().start();
    try {
      assertThat(child.waitFor(90, TimeUnit.SECONDS)).isTrue();
      assertThat(child.exitValue()).isZero();
    } finally {
      child.destroyForcibly();
    }
  }

  /** G1. The library alone does not require the app to supply a registry. */
  @Test
  void holdsEventsWhenMicrometerHasNoRegistry() throws Exception {
    var topic = "t" + UUID.randomUUID();
    try (var app = new SpringApplicationBuilder(App.class).properties(settings(topic)).run()) {
      assertThat(app.getBeansOfType(MeterRegistry.class)).isEmpty();
      producer.send(new ProducerRecord<>(topic, SECRET, SECRET)).get();
      var operations = app.getBean(OrkaOperations.class);
      await()
          .atMost(TIMEOUT)
          .until(() -> operations.list("orders", topic, true, null, 1).size() == 1);
    }
  }

  /** G1. An unknown count must not look like an empty database before the first query. */
  @Test
  void reportsUnknownUntilTheFirstSnapshot() {
    var registry = new SimpleMeterRegistry();
    var metrics = new MicrometerMetrics(registry);
    try {
      metrics.register("orders", "payments", 3, org.mockito.Mockito.mock());
      assertThat(
              registry.getMeters().stream()
                  .filter(m -> m.getId().getName().startsWith("orka.held.")))
          .hasSize(5)
          .allSatisfy(m -> assertThat(((Gauge) m).value()).isNaN());
    } finally {
      metrics.destroy();
      registry.close();
    }
  }

  /** G1. Holds stay visible through a query outage without exposing customers in logs or tags. */
  @Test
  void reportsHoldsRetriesAndFallbackWithoutCustomerData(CapturedOutput output) throws Exception {
    var topic = "t" + UUID.randomUUID();
    try (var app =
        new SpringApplicationBuilder(App.class, Registry.class).properties(settings(topic)).run()) {
      var registry = app.getBean(SimpleMeterRegistry.class);
      var operations = app.getBean(OrkaOperations.class);
      await().atMost(TIMEOUT).until(() -> registry.get("orka.held.events").gauge().value() == 0);
      for (String key : List.of("a", "a", "b", "c")) {
        var record = new ProducerRecord<>(topic, 0, key + SECRET, SECRET);
        if (!key.equals("b")) {
          record.headers().add("required", SECRET.getBytes(UTF_8));
        }
        producer.send(record).get();
      }
      await().atMost(TIMEOUT).until(() -> output.getAll().contains("ORKA could not finish"));
      var blocked = registry.get("orka.partitions.blocked").gauge();
      assertThat(blocked.value()).isOne();
      var holds = operations.list("orders", topic, false, null, 10);
      var unreadable = holds.stream().filter(HeldKey::needsAttention).findFirst().orElseThrow();
      operations.retry(unreadable.id());
      await()
          .atMost(TIMEOUT)
          .until(
              () -> registry.get("orka.retries").tag("outcome", "failure").counter().count() == 1);
      app.getBean(App.class).fixed = true;
      operations.retry(
          holds.stream().filter(h -> !h.needsAttention()).findFirst().orElseThrow().id());
      await()
          .atMost(TIMEOUT)
          .until(() ->
              blocked.value() == 0 && registry.get("orka.hold.duration").timer().count() == 1);
      assertThat(registry.get("orka.fallbacks").counter().count()).isOne();
      assertThat(registry.get("orka.holds.started").counter().count()).isEqualTo(3);
      assertThat(registry.get("orka.retries").tag("outcome", "success").counter().count())
          .isEqualTo(2);
      var timer = registry.get("orka.hold.duration").timer();
      assertThat(timer.count()).isOne();
      assertThat(timer.totalTime(TimeUnit.SECONDS)).isPositive();
      var metrics = app.getBean(MicrometerMetrics.class);
      var store = app.getBean(OrkaDatabase.class).store();
      metrics.refresh(store);
      assertThat(registry.get("orka.held.keys").tag("state", "waiting").gauge().value()).isOne();
      assertThat(registry.get("orka.held.keys").tag("state", "needs-attention").gauge().value())
          .isOne();
      var events = registry.get("orka.held.events").gauge();
      assertThat(events.value()).isEqualTo(2);
      assertThat(registry.get("orka.held.oldest.age").gauge().value()).isPositive();
      assertThat(registry.get("orka.held.limit.used").gauge().value()).isEqualTo(2.0 / 3);
      var meters =
          registry.getMeters().stream()
              .filter(m -> m.getId().getName().startsWith("orka."))
              .toList();
      assertThat(meters)
          .hasSize(11)
          .allSatisfy(m -> {
            assertThat(m.getId().getTag("group")).isEqualTo("orders");
            assertThat(m.getId().getTag("topic")).isEqualTo(topic);
            assertThat(m.getId().getTags().toString()).doesNotContain(SECRET);
          });
      var remaining = operations.list("orders", topic, false, null, 10);
      var sql = app.getBean(JdbcTemplate.class);
      sql.execute("alter table orka.held_event rename held_at to missing");
      try {
        for (var key : remaining) {
          operations.skip(key.id(), key.oldestPosition(), "operator", "unreadable");
        }
        assertThat(timer.count()).isEqualTo(3);
        metrics.refresh(store);
        metrics.refresh(store);
        assertThat(events.value()).isEqualTo(2);
      } finally {
        sql.execute("alter table orka.held_event rename missing to held_at");
      }
      metrics.refresh(store);
      assertThat(output).containsOnlyOnce("ORKA could not refresh");
      assertThat(meters.stream().filter(m -> m.getId().getName().startsWith("orka.held.")))
          .allSatisfy(m -> {
            assertThat(m.getId().getDescription()).contains("maximum", "sum");
            assertThat(((Gauge) m).value()).isZero();
          });
    }
    assertThat(output)
        .doesNotContain(SECRET)
        .containsOnlyOnce("80%")
        .contains("IllegalStateException");
    assertThat(output.getAll().lines().filter(line -> line.contains("needs attention")))
        .hasSize(2)
        .allMatch(line -> line.contains("WARN") && line.contains("offset 2"));
  }

  static class Registry {
    @Bean
    SimpleMeterRegistry registry() {
      return new SimpleMeterRegistry();
    }
  }

  @SpringBootConfiguration
  @EnableAutoConfiguration
  static class App {
    volatile boolean fixed;

    public static void main(String[] settings) {
      org.assertj.core.api.Assertions.assertThatThrownBy(
              () -> Class.forName("io.micrometer.core.instrument.MeterRegistry"))
          .isInstanceOf(ClassNotFoundException.class);
      try (ConfigurableApplicationContext app =
          new SpringApplicationBuilder(App.class).properties(settings).run()) {
        var operations = app.getBean(OrkaOperations.class);
        var topic = app.getEnvironment().getRequiredProperty("topic");
        await()
            .atMost(Duration.ofSeconds(60))
            .until(() -> operations.list("orders", topic, true, null, 1).size() == 1);
      }
    }

    @OrderedRetry(initialDelay = "1h", maxDelay = "1h", maxHeldPerPartition = "3")
    @KafkaListener(groupId = "orders", topics = "${topic}")
    void handle(ConsumerRecord<String, String> record, @Header("required") byte[] required) {
      if (!fixed || record.key().startsWith("c")) {
        throw new IllegalStateException(SECRET);
      }
    }
  }
}
