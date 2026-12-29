package io.github.ap3008.orka.spring.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.ap3008.orka.core.internal.LeaseStore.Lease;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.spring.OrderedRetry;
import io.github.ap3008.orka.store.postgres.internal.PostgresHoldStore;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.annotation.KafkaListener;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Failed events are held and everything else carries on, on real Kafka and PostgreSQL. */
@Timeout(180)
@ExtendWith(OutputCaptureExtension.class)
class HoldTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(60);
  private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");
  private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18");

  /** Also the name of the consumer group. */
  private String topic;

  @BeforeAll
  static void startContainers() {
    Startables.deepStart(KAFKA, POSTGRES).join();
  }

  @AfterAll
  static void stopContainers() {
    KAFKA.stop();
    POSTGRES.stop();
  }

  @BeforeEach
  void nameTopic() {
    topic = "t" + UUID.randomUUID();
  }

  /** G1 and G3. */
  @ParameterizedTest
  @CsvSource({
    "RECORD, java.lang.IllegalStateException",
    "BATCH, java.lang.IllegalStateException",
    "RECORD, java.lang.ClassCastException",
    "BATCH, java.lang.ClassCastException"
  })
  void holdsTheFailedCustomerAndHandlesTheOthers(String ackMode, String failure) throws Exception {
    createTopic(1);
    send(0, "sam", "fail deposit");
    send(0, "priya", "deposit");
    send(0, "sam", "withdrawal");

    try (var app = start("spring.kafka.listener.ack-mode=" + ackMode, "failure=" + failure)) {
      await().atMost(TIMEOUT).until(() -> held().size() == 2);
      awaitProgress(0, 3);

      assertThat(runs(app)).containsExactly("0 sam fail deposit", "0 priya deposit");
      assertThat(held()).containsExactly("0 fail deposit", "0 withdrawal");
      assertThat(query("select last_error from orka.held_event where topic = ? and attempts = 1"))
          .containsExactly(failure + ": boom");

      var event = claim().event();
      assertThat(event.position()).isZero();
      assertThat(event.key()).isEqualTo("sam".getBytes(UTF_8));
      assertThat(event.value()).isEqualTo("fail deposit".getBytes(UTF_8));
      assertThat(event.headers()).extracting(RawEvent.Header::name).containsExactly("trace");
      assertThat(event.headers().getFirst().value()).isEqualTo("abc".getBytes(UTF_8));
    }
  }

  private Lease claim() {
    var store = new PostgresHoldStore(database());
    return await()
        .atMost(TIMEOUT)
        .until(() -> store.claim(topic, topic, Duration.ofSeconds(30)), Objects::nonNull);
  }

  private void createTopic(int partitions) throws Exception {
    try (var admin = Admin.create(kafka())) {
      admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
    }
  }

  private void send(int partition, String key, String value) throws Exception {
    var trace = new RecordHeader("trace", "abc".getBytes(UTF_8));
    try (var producer =
        new KafkaProducer<>(kafka(), new StringSerializer(), new StringSerializer())) {
      producer.send(new ProducerRecord<>(topic, partition, key, value, List.of(trace))).get();
    }
  }

  private void awaitProgress(int partition, long expected) {
    await().atMost(TIMEOUT).until(() -> progress(partition) == expected);
  }

  /** The position saved in Kafka, or -1 if there is none. */
  private long progress(int partition) throws Exception {
    try (var admin = Admin.create(kafka())) {
      var saved =
          admin
              .listConsumerGroupOffsets(topic)
              .partitionsToOffsetAndMetadata()
              .get()
              .get(new TopicPartition(topic, partition));
      return saved == null ? -1 : saved.offset();
    }
  }

  private static Map<String, Object> kafka() {
    return Map.of("bootstrap.servers", KAFKA.getBootstrapServers());
  }

  /** The partition and value of every stored event, in order. */
  private List<String> held() {
    return query(
        "select partition || ' ' || convert_from(record_value, 'UTF8') from orka.held_event"
            + " where topic = ? order by partition, record_offset");
  }

  private List<String> query(String sql) {
    return new JdbcTemplate(database()).queryForList(sql, String.class, topic);
  }

  private static DataSource database() {
    return new DriverManagerDataSource(
        POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
  }

  private ConfigurableApplicationContext start(String... settings) {
    var common =
        Stream.of(
            "topic=" + topic,
            "failure=java.lang.IllegalStateException",
            "spring.datasource.url=" + POSTGRES.getJdbcUrl(),
            "spring.datasource.username=" + POSTGRES.getUsername(),
            "spring.datasource.password=" + POSTGRES.getPassword(),
            "spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
            "spring.kafka.consumer.auto-offset-reset=earliest");
    var properties = Stream.concat(common, Stream.of(settings)).toArray(String[]::new);
    return new SpringApplicationBuilder(App.class).properties(properties).run();
  }

  private static List<String> runs(ConfigurableApplicationContext app) {
    return app.getBean(App.class).runs.stream().map(Run::text).toList();
  }

  record Run(String text, String thread, long nanos) {}

  /** Its handler fails for every event whose value starts with "fail". */
  @SpringBootConfiguration
  @EnableAutoConfiguration
  static class App {

    final List<Run> runs = new CopyOnWriteArrayList<>();

    @Value("${failure}")
    Class<? extends RuntimeException> failure;

    @OrderedRetry
    @KafkaListener(id = "payments", groupId = "${topic}", topics = "${topic}")
    void handle(ConsumerRecord<String, String> record) throws Exception {
      var text = record.partition() + " " + record.key() + " " + record.value();
      runs.add(new Run(text, Thread.currentThread().getName(), System.nanoTime()));
      if (record.value().startsWith("fail")) {
        throw failure.getConstructor(String.class).newInstance("boom");
      }
    }
  }
}
