package io.github.ap3008.orka.spring.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.ap3008.orka.core.internal.OperatorStore.HeldKey;
import io.github.ap3008.orka.core.internal.OperatorStore.Retry;
import io.github.ap3008.orka.core.internal.OperatorStore.State;
import io.github.ap3008.orka.core.testing.TestVersions;
import io.github.ap3008.orka.spring.OrderedRetry;
import io.github.ap3008.orka.spring.internal.RawBytesTest.Payment;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.AfterParameterizedClassInvocation;
import org.junit.jupiter.params.BeforeParameterizedClassInvocation;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.messaging.converter.MessageConversionException;
import org.springframework.messaging.handler.annotation.Payload;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * ADR 0006 on real Kafka and PostgreSQL, with and without Spring's {@code
 * ErrorHandlingDeserializer}. The tests share an app, and each has a partition of its own.
 */
@Timeout(180)
@ParameterizedClass(name = "errorHandlingDeserializer={0}")
@ValueSource(booleans = {false, true})
@ExtendWith(OutputCaptureExtension.class)
class UnreadableEventsTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(60);
  private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");
  private static final PostgreSQLContainer POSTGRES = TestVersions.postgres();
  private static final AtomicInteger PARTITIONS = new AtomicInteger();

  private static KafkaProducer<String, String> producer;

  /** Also the name of the consumer group. */
  private static String topic;

  private static ConfigurableApplicationContext shared;

  @Parameter boolean errorHandling;

  private int partition;

  @BeforeAll
  static void startContainers() {
    Startables.deepStart(KAFKA, POSTGRES).join();
    producer = new KafkaProducer<>(kafka(), new StringSerializer(), new StringSerializer());
  }

  @AfterAll
  static void stopContainers() {
    producer.close();
    KAFKA.stop();
    POSTGRES.stop();
  }

  @BeforeParameterizedClassInvocation
  static void startSharedApp(boolean errorHandling) throws Exception {
    topic = "t" + UUID.randomUUID();
    PARTITIONS.set(0);
    createTopics();
    shared = start(errorHandling, JacksonJsonDeserializer.class);
  }

  @AfterParameterizedClassInvocation
  static void stopSharedApp() {
    shared.close();
  }

  @BeforeEach
  void choosePartition() {
    partition = PARTITIONS.getAndIncrement();
  }

  /** G1, G2 and G3. The unreadable event is also the first one of its partition. */
  @Test
  void holdsBrokenJsonForAttentionAtOnce() throws Exception {
    send("sam", "{broken");
    send("priya", "{\"amount\":1}");
    send("sam", "{\"amount\":2}");

    var sam = awaitAttention(shared, 2);

    assertThat(sam.key()).isEqualTo("sam".getBytes(UTF_8));
    assertThat(sam.error()).startsWith("tools.jackson.core.exc.StreamReadException: ");
    await().atMost(TIMEOUT).until(() -> runs(shared).equals(List.of("priya 1 consumer")));
  }

  /** G1, G2 and G3. The JSON is a valid event, but another one than the handler takes. */
  @Test
  void holdsJsonThatDoesNotFitTheHandlerForAttentionAtOnce(CapturedOutput output) throws Exception {
    send("sam", "{\"reason\":\"classified\"}", header("__TypeId__", Refund.class.getName()));
    send("priya", "{\"amount\":1}");
    send("sam", "{\"amount\":2}");

    var sam = awaitAttention(shared, 2);

    assertThat(sam.error())
        .contains("Cannot convert from [" + Refund.class.getName() + "]", "classified");
    await().atMost(TIMEOUT).until(() -> runs(shared).equals(List.of("priya 1 consumer")));
    assertThat(output).doesNotContain("classified");
  }

  /** G1 and G2. Broken bytes can still be a key, so later events with the same bytes wait. */
  @Test
  void holdsAnUnreadableKeyUnderItsRawBytes() throws Exception {
    var keys = topic + "-keys";
    producer.send(new ProducerRecord<>(keys, partition, "sam", "{\"amount\":1}")).get();
    producer
        .send(new ProducerRecord<>(keys, partition, "\0\0\0\0\0\0\0\7", "{\"amount\":2}"))
        .get();
    producer.send(new ProducerRecord<>(keys, partition, "sam", "{\"amount\":3}")).get();

    var sam = awaitAttention(shared, 2);

    assertThat(sam.key()).isEqualTo("sam".getBytes(UTF_8));
    await().atMost(TIMEOUT).until(() -> runs(shared).equals(List.of("7 2 consumer")));
  }

  /** G2. The handler can throw the same type as Spring, and then a retry may help. */
  @Test
  void retriesAConversionErrorOfTheHandlerItself() throws Exception {
    failOnConsumer(new MessageConversionException("boom"));

    send("sam", "{\"amount\":1}");

    await()
        .atMost(TIMEOUT)
        .until(() -> runs(shared).equals(List.of("sam 1 consumer", "sam 1 worker")));
    await().atMost(TIMEOUT).until(() -> holds(shared).isEmpty());
  }

  /** G1 and G2. The worker goes on only once all three events are held. */
  @Test
  void needsAttentionOnceAWorkerReachesBrokenJson() throws Exception {
    failOnConsumer(new IllegalStateException("boom"));
    var app = shared.getBean(App.class);
    var failing = app.failure;
    app.failure =
        record -> {
          failing.maybeThrow(record);
          await().atMost(TIMEOUT).until(() -> holds(shared).getFirst().heldEvents() == 3);
        };

    send("sam", "{\"amount\":1}");
    send("sam", "{broken");
    send("sam", "{\"amount\":3}");

    var sam = awaitAttention(shared, 2);

    assertThat(sam.oldestPosition()).isEqualTo(1);
    assertThat(runs(shared)).containsExactly("sam 1 consumer", "sam 1 worker");
  }

  /** G1 and G2. Neither the log nor the handler gets to see the error. */
  @Test
  void aFixedAppReadsTheRawBytesAgainWhenAnOperatorRetries(CapturedOutput output) throws Exception {
    var usual = topic;
    topic = "t" + UUID.randomUUID();
    try {
      createTopics();
      send("sam", "{\"amount\":classified}", header("trace", "abc"));
      send("sam", "{\"amount\":2}", header("trace", "abc"));
      HeldKey sam;
      try (var broken = start(errorHandling, JacksonJsonDeserializer.class)) {
        sam = awaitAttention(broken, 2);
        assertThat(sam.error()).contains("classified");
        assertThat(runs(broken)).isEmpty();
      }

      try (var fixed = start(errorHandling, ForgivingDeserializer.class)) {
        var store = fixed.getBean(OrkaDatabase.class).store();
        assertThat(store.retry(sam.partition(), sam.keyHash())).isEqualTo(Retry.DUE);

        await().atMost(TIMEOUT).until(() -> holds(fixed).isEmpty());
        assertThat(runs(fixed)).containsExactly("sam 0 worker", "sam 2 worker");
        assertThat(fixed.getBean(App.class).runs)
            .allSatisfy(run -> assertThat(run.headers()).containsExactly("trace"));
      }
    } finally {
      topic = usual;
    }
    assertThat(output).doesNotContain("classified");
  }

  private void failOnConsumer(RuntimeException failure) {
    int own = partition;
    shared.getBean(App.class).failure =
        record -> {
          if (record.partition() == own && !onWorker()) {
            throw failure;
          }
        };
  }

  private static Header header(String name, String value) {
    return new RecordHeader(name, value.getBytes(UTF_8));
  }

  private HeldKey awaitAttention(ConfigurableApplicationContext app, long heldEvents) {
    await()
        .atMost(TIMEOUT)
        .until(() ->
            holds(app).stream()
                .anyMatch(
                    key -> key.state() == State.NEEDS_ATTENTION && key.heldEvents() == heldEvents));
    var holds = holds(app);
    assertThat(holds).hasSize(1);
    assertThat(holds.getFirst().attempts()).isEqualTo(1);
    return holds.getFirst();
  }

  private List<HeldKey> holds(ConfigurableApplicationContext app) {
    return Stream.of(topic, topic + "-keys")
        .flatMap(name ->
            app.getBean(OrkaDatabase.class).store().list(name, name, false, null, 100).stream())
        .filter(key -> key.partition().partition() == partition)
        .toList();
  }

  private List<String> runs(ConfigurableApplicationContext app) {
    return app.getBean(App.class).runs.stream()
        .filter(run -> run.partition() == partition)
        .map(Run::text)
        .toList();
  }

  private void send(String key, String value, Header... headers) throws Exception {
    producer.send(new ProducerRecord<>(topic, partition, key, value, List.of(headers))).get();
  }

  private static void createTopics() throws Exception {
    try (var admin = Admin.create(kafka())) {
      admin
          .createTopics(
              List.of(
                  new NewTopic(topic, 8, (short) 1), new NewTopic(topic + "-keys", 8, (short) 1)))
          .all()
          .get();
    }
  }

  private static Map<String, Object> kafka() {
    return Map.of("bootstrap.servers", KAFKA.getBootstrapServers());
  }

  private static ConfigurableApplicationContext start(
      boolean errorHandling, Class<?> valueDeserializer) {
    var consumer = "spring.kafka.consumer.";
    var wrapper = ErrorHandlingDeserializer.class;
    return new SpringApplicationBuilder(App.class)
        .properties(
            "topic=" + topic,
            "key-deserializer=" + (errorHandling ? wrapper : LongDeserializer.class).getName(),
            "spring.datasource.url=" + POSTGRES.getJdbcUrl(),
            "spring.datasource.username=" + POSTGRES.getUsername(),
            "spring.datasource.password=" + POSTGRES.getPassword(),
            "spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
            consumer + "auto-offset-reset=earliest",
            consumer
                + "value-deserializer="
                + (errorHandling ? wrapper : valueDeserializer).getName(),
            consumer
                + "properties[spring.deserializer.value.delegate.class]="
                + valueDeserializer.getName(),
            consumer
                + "properties[spring.deserializer.key.delegate.class]="
                + LongDeserializer.class.getName(),
            consumer + "properties[spring.json.value.default.type]=" + Payment.class.getName(),
            consumer + "properties[spring.json.trusted.packages]=*")
        .run();
  }

  private static boolean onWorker() {
    return Thread.currentThread().getName().startsWith("orka-");
  }

  record Refund(String reason) {}

  /** The fixed version of the app reads every payment, and takes 0 for a broken amount. */
  public static class ForgivingDeserializer implements Deserializer<Payment> {

    @Override
    public Payment deserialize(String topic, byte[] data) {
      var digits = new String(data, UTF_8).replaceAll("\\D", "");
      return new Payment(digits.isEmpty() ? 0 : Integer.parseInt(digits));
    }
  }

  record Run(int partition, String text, List<String> headers) {}

  @FunctionalInterface
  interface Failure {
    void maybeThrow(ConsumerRecord<?, ?> record);
  }

  @SpringBootConfiguration
  @EnableAutoConfiguration
  static class App {

    final List<Run> runs = new CopyOnWriteArrayList<>();
    volatile Failure failure = record -> {};

    @OrderedRetry
    @KafkaListener(groupId = "${topic}", topics = "${topic}")
    void handle(@Payload Payment payment, ConsumerRecord<String, ?> record) {
      run(record, payment);
    }

    @OrderedRetry
    @KafkaListener(
        groupId = "${topic}-keys",
        topics = "${topic}-keys",
        properties = "key.deserializer=${key-deserializer}")
    void handleNumberedCustomer(ConsumerRecord<Long, Payment> record) {
      run(record, record.value());
    }

    private void run(ConsumerRecord<?, ?> record, Payment payment) {
      var where = onWorker() ? " worker" : " consumer";
      var headers = Stream.of(record.headers().toArray()).map(Header::key).toList();
      runs.add(new Run(record.partition(), record.key() + " " + payment.amount() + where, headers));
      failure.maybeThrow(record);
    }
  }
}
