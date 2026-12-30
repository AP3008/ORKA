package io.github.ap3008.orka.spring.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.ap3008.orka.core.testing.TestVersions;
import io.github.ap3008.orka.spring.HeldKey;
import io.github.ap3008.orka.spring.OrderedRetry;
import io.github.ap3008.orka.spring.OrkaOperations;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * What an operator can do in a running app, on real Kafka and PostgreSQL, through the public bean
 * only. An event that can't be read needs attention at once, so most tests use one.
 */
@Timeout(180)
@ExtendWith(OutputCaptureExtension.class)
class OperatorTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(60);
  private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");
  private static final PostgreSQLContainer POSTGRES = TestVersions.postgres();

  private static KafkaProducer<String, String> producer;

  /** Whether the app can read broken events, and its handler no longer has the bug. */
  private static volatile boolean fixed;

  /** Also the name of the consumer group. */
  private String topic;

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

  @BeforeEach
  void startBroken() {
    topic = "t" + UUID.randomUUID();
    fixed = false;
  }

  /** G1 and G2. Only the 98 failures in between are left out, which would take over an hour. */
  @Test
  void retryingAKeyRunsItsEventsInOrder() throws Exception {
    try (var app = start(OrderedApp.class)) {
      send("sam", "bug 1");
      send("sam", "2");
      send("sam", "3");
      await()
          .atMost(TIMEOUT)
          .until(() -> holds(app).stream().anyMatch(key -> key.heldEvents() == 3));
      new JdbcTemplate(app.getBean(DataSource.class))
          .update(
              "update orka.held_event set attempts = 99 where topic = ? and record_offset = 0",
              topic);
      var sam = awaitAttention(app, 1).getFirst();
      assertThat(sam.key()).isEqualTo("sam".getBytes(UTF_8));
      assertThat(sam.error()).isEqualTo("java.lang.IllegalStateException: bug");
      assertThat(runs(app)).isEmpty();

      fixed = true;
      orka(app).retry(sam.id());

      await().atMost(TIMEOUT).until(() -> holds(app).isEmpty());
      assertThat(runs(app)).containsExactly("sam bug 1", "sam 2", "sam 3");
    }
  }

  /** G2. */
  @Test
  void skippingTheOldestEventLetsTheNextOneRunWithin2Seconds() throws Exception {
    try (var app = start(OrderedApp.class)) {
      send("sam", "broken 1");
      send("sam", "2");
      var sam = awaitAttention(app, 1).getFirst();
      await().atMost(TIMEOUT).until(() -> holds(app).getFirst().heldEvents() == 2);

      orka(app).skip(sam.id(), sam.oldestPosition(), "Ada", "bad data");

      await().atMost(Duration.ofSeconds(2)).until(() -> runs(app).equals(List.of("sam 2")));
      await().atMost(TIMEOUT).until(() -> holds(app).isEmpty());
    }
  }

  /** G1. */
  @Test
  void retryAllRestarts20KeysThatNeedAttention() throws Exception {
    try (var app = start(OrderedApp.class)) {
      for (int i = 0; i < 20; i++) {
        send("customer " + i, "broken");
      }
      awaitAttention(app, 20);

      fixed = true;
      assertThat(orka(app).retryAll(topic, topic)).isEqualTo(20);

      await().atMost(TIMEOUT).until(() -> holds(app).isEmpty());
      assertThat(runs(app)).hasSize(20).doesNotHaveDuplicates();
    }
  }

  /** G1 and G4. The app without the annotation can still list and skip what is held. */
  @Test
  void anAppWithoutTheAnnotationWarnsAboutHeldEvents(CapturedOutput output) throws Exception {
    try (var app = start(OrderedApp.class)) {
      send("customer sam", "broken");
      send("customer priya", "broken");
      awaitAttention(app, 2);
    }

    try (var app = start(PlainApp.class)) {
      await()
          .atMost(TIMEOUT)
          .untilAsserted(() ->
              assertThat(output.getOut().lines().filter(line -> line.contains(topic + ": 2.")))
                  .singleElement()
                  .asString()
                  .contains(
                      "WARN",
                      "won't be retried by this app",
                      "group " + topic + " and topic " + topic + ": 2."));
      for (var key : holds(app)) {
        orka(app).skip(key.id(), key.oldestPosition(), "Ada", "bad data");
      }
      assertThat(holds(app)).isEmpty();
    }
    assertThat(output).doesNotContain("customer sam", "customer priya");
  }

  private List<HeldKey> awaitAttention(ConfigurableApplicationContext app, int keys) {
    await()
        .atMost(TIMEOUT)
        .until(() -> holds(app).stream().filter(HeldKey::needsAttention).count() == keys);
    return holds(app);
  }

  private List<HeldKey> holds(ConfigurableApplicationContext app) {
    return orka(app).list(topic, topic, false, null, 100);
  }

  private static OrkaOperations orka(ConfigurableApplicationContext app) {
    return app.getBean(OrkaOperations.class);
  }

  private static List<String> runs(ConfigurableApplicationContext app) {
    return app.getBean(OrderedApp.class).runs;
  }

  private void send(String key, String value) throws Exception {
    producer.send(new ProducerRecord<>(topic, key, value)).get();
  }

  private ConfigurableApplicationContext start(Class<?> app) {
    return new SpringApplicationBuilder(app)
        .properties(
            "topic=" + topic,
            "spring.datasource.url=" + POSTGRES.getJdbcUrl(),
            "spring.datasource.username=" + POSTGRES.getUsername(),
            "spring.datasource.password=" + POSTGRES.getPassword(),
            "spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
            "spring.kafka.consumer.auto-offset-reset=earliest",
            "spring.kafka.consumer.value-deserializer=" + FixableDeserializer.class.getName())
        .run();
  }

  public static class FixableDeserializer implements Deserializer<String> {

    @Override
    public String deserialize(String topic, byte[] data) {
      var text = new String(data, UTF_8);
      if (text.startsWith("broken") && !fixed) {
        throw new IllegalArgumentException("broken");
      }
      return text;
    }
  }

  @SpringBootConfiguration
  @EnableAutoConfiguration
  static class OrderedApp {

    final List<String> runs = new CopyOnWriteArrayList<>();

    @OrderedRetry
    @KafkaListener(groupId = "${topic}", topics = "${topic}")
    void handle(ConsumerRecord<String, String> record) {
      if (record.value().startsWith("bug") && !fixed) {
        throw new IllegalStateException("bug");
      }
      runs.add(record.key() + " " + record.value());
    }
  }

  @SpringBootConfiguration
  @EnableAutoConfiguration
  static class PlainApp {

    @KafkaListener(groupId = "${topic}", topics = "${topic}")
    void handle(ConsumerRecord<String, String> record) {}
  }
}
