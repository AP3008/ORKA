package io.github.ap3008.orka.spring.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.spring.OrderedRetry;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.utils.Utils;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.SerializationUtils;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Proves ADR 0001: ORKA has every event as it arrived, and nobody else notices. */
class RawBytesTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(60);
  private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");
  private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18");
  private static final Header TYPE = header("__TypeId__", Payment.class.getName());
  private static final Header TRACE = header("trace", "abc");

  @BeforeAll
  static void startContainers() {
    Startables.deepStart(KAFKA, POSTGRES).join();
  }

  @AfterAll
  static void stopContainers() {
    KAFKA.stop();
    POSTGRES.stop();
  }

  @ParameterizedTest
  @CsvSource({
    "RECORD, classic, JacksonJsonDeserializer",
    "RECORD, classic, ErrorHandlingDeserializer",
    "RECORD, consumer, JacksonJsonDeserializer",
    "RECORD, consumer, ErrorHandlingDeserializer",
    "BATCH, classic, JacksonJsonDeserializer",
    "BATCH, classic, ErrorHandlingDeserializer",
    "BATCH, consumer, JacksonJsonDeserializer",
    "BATCH, consumer, ErrorHandlingDeserializer"
  })
  void keepsRawBytesAndChangesNothingElse(String ackMode, String protocol, String deserializer)
      throws Exception {
    var spring = "org.springframework.kafka.support.serializer.";
    check(
        "\"hello\"",
        "spring.kafka.listener.ack-mode=" + ackMode,
        "spring.kafka.consumer.properties[group.protocol]=" + protocol,
        "spring.kafka.consumer.value-deserializer=" + spring + deserializer,
        "spring.kafka.consumer.properties[spring.deserializer.value.delegate.class]="
            + (spring + "JacksonJsonDeserializer"),
        "spring.kafka.consumer.properties[spring.json.trusted.packages]=*");
  }

  /** The JSON deserializer refuses a second configuration, so this also proves it gets none. */
  @Test
  void worksWithDeserializersGivenAsConfiguredInstances() throws Exception {
    check(
        "hello",
        "instances=true",
        "spring.kafka.consumer.properties[spring.json.trusted.packages]=ignored");
  }

  private static void check(String expectedText, String... settings) throws Exception {
    var topic = "t" + UUID.randomUUID();
    var readable =
        List.of(
            event(topic, "sam", "{\"amount\":1}", TRACE, TYPE),
            event(topic, null, "{\"amount\":2}", TYPE),
            event(topic, "sam", null, TRACE),
            event(topic, null, null, TRACE));
    var broken = event(topic + "-broken", "sam", "{broken", TYPE, TRACE);
    var afterBroken = event(topic + "-broken", "sam", "{\"amount\":3}", TYPE);
    var text = event(topic + "-text", "priya", "\"hello\"", TRACE);
    send(Stream.concat(readable.stream(), Stream.of(broken, afterBroken, text)).toList());

    var common =
        Stream.of(
            "topic=" + topic,
            "spring.datasource.url=" + POSTGRES.getJdbcUrl(),
            "spring.datasource.username=" + POSTGRES.getUsername(),
            "spring.datasource.password=" + POSTGRES.getPassword(),
            "spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
            "spring.kafka.consumer.auto-offset-reset=earliest");
    var properties = Stream.concat(common, Stream.of(settings)).toArray(String[]::new);
    try (var app = new SpringApplicationBuilder(App.class).properties(properties).run()) {
      var seen = app.getBean(Seen.class);
      await().atMost(TIMEOUT).until(() -> seen.plain.size() == 4 && seen.ordered.size() == 6);

      var expected =
          List.of(
              new Handled(topic, "sam", new Payment(1), List.of(TRACE)),
              new Handled(topic, null, new Payment(2), List.of()),
              new Handled(topic, "sam", null, List.of(TRACE)),
              new Handled(topic, null, null, List.of(TRACE)));
      assertEquals(expected, seen.plain);
      assertEquals(expected, seen.orderedOn(topic));
      assertEquals(
          List.of(new Handled(broken.topic(), "sam", new Payment(3), List.of())),
          seen.orderedOn(broken.topic()));
      assertEquals(
          List.of(new Handled(text.topic(), "priya", expectedText, List.of(TRACE))),
          seen.orderedOn(text.topic()));

      assertRawEvents(readable, seen.raw.get(topic));
      assertRawEvents(List.of(broken, afterBroken), seen.raw.get(broken.topic()));
      assertRawEvents(List.of(text), seen.raw.get(text.topic()));
      var error = seen.raw.get(broken.topic()).getFirst().rawValue.error();
      assertArrayEquals(broken.value(), error.getData());

      assertEquals(1, seen.givenUp.size());
      assertBytesAreLeftForTheErrorHandler(broken.value(), seen.givenUp.getFirst());
      assertTrue(app.getBean(KafkaListenerEndpointRegistry.class).isRunning());
    }
  }

  private static void assertRawEvents(
      List<ProducerRecord<byte[], byte[]>> sent, List<RawPartsHeader> raw) {
    assertEquals(sent.size(), raw.size());
    for (int i = 0; i < sent.size(); i++) {
      assertArrayEquals(sent.get(i).key(), bytes(raw.get(i).rawKey));
      assertArrayEquals(sent.get(i).value(), bytes(raw.get(i).rawValue));
      assertEquals(List.of(sent.get(i).headers().toArray()), raw.get(i).headers);
    }
  }

  private static void assertBytesAreLeftForTheErrorHandler(
      byte[] bytes, ConsumerRecord<?, ?> record) {
    var name = KafkaUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER;
    var headers = Stream.of(record.headers().toArray()).map(Header::key).toList();
    assertEquals(List.of("trace", name), headers);
    var log = new LogAccessor(RawBytesTest.class);
    assertArrayEquals(
        bytes, SerializationUtils.getExceptionFromHeader(record, name, log).getData());
  }

  private static void send(List<ProducerRecord<byte[], byte[]>> events) throws Exception {
    Map<String, Object> config = Map.of("bootstrap.servers", KAFKA.getBootstrapServers());
    var serializer = new ByteArraySerializer();
    try (var producer = new KafkaProducer<>(config, serializer, serializer)) {
      for (var event : events) {
        producer.send(event).get();
      }
    }
  }

  private static ProducerRecord<byte[], byte[]> event(
      String topic, @Nullable String key, @Nullable String value, Header... headers) {
    return new ProducerRecord<>(topic, null, bytes(key), bytes(value), List.of(headers));
  }

  private static Header header(String name, String value) {
    return new RecordHeader(name, bytes(value));
  }

  private static byte @Nullable [] bytes(@Nullable String text) {
    return text == null ? null : text.getBytes(UTF_8);
  }

  private static byte @Nullable [] bytes(RawPartsHeader.@Nullable Part part) {
    return part == null ? null : Utils.toArray(part.bytes());
  }

  record Payment(int amount) {}

  record Handled(
      String topic, @Nullable Object key, @Nullable Object value, List<Header> headers) {}

  /** What ORKA's wrapper, the two kinds of handler and the app's error handler were given. */
  static class Seen {
    final Map<String, List<RawPartsHeader>> raw = new ConcurrentHashMap<>();
    final List<Handled> ordered = new CopyOnWriteArrayList<>();
    final List<Handled> plain = new CopyOnWriteArrayList<>();
    final List<ConsumerRecord<?, ?>> givenUp = new CopyOnWriteArrayList<>();

    List<Handled> orderedOn(String topic) {
      return ordered.stream().filter(event -> event.topic().equals(topic)).toList();
    }
  }

  @SpringBootConfiguration
  @EnableAutoConfiguration
  static class App {

    private final Seen seen = new Seen();

    @Bean
    Seen seen() {
      return seen;
    }

    @Bean
    @ConditionalOnProperty("instances")
    DefaultKafkaConsumerFactory<Object, Object> consumerFactory(KafkaProperties properties) {
      var json = new JacksonJsonDeserializer<>(Object.class);
      json.addTrustedPackages("*");
      var configs = KafkaConfigBuilder.of(properties).consumer().build();
      var factory = new DefaultKafkaConsumerFactory<Object, Object>(configs);
      factory.setValueDeserializer(json);
      factory.setConfigureDeserializers(false);
      return factory;
    }

    /** Runs right before ORKA's wrapper, so it sees what the wrapper gets. */
    @Bean
    RecordInterceptor<Object, Object> interceptor() {
      return (record, consumer) -> {
        if (consumer.groupMetadata().groupId().startsWith("ordered")) {
          var raw = RawPartsHeader.take(record);
          seen.raw.computeIfAbsent(record.topic(), t -> new CopyOnWriteArrayList<>()).add(raw);
          record.headers().add(raw);
        }
        return record;
      };
    }

    @Bean
    DefaultErrorHandler errorHandler() {
      return new DefaultErrorHandler((record, failure) -> seen.givenUp.add(record));
    }

    @OrderedRetry
    @KafkaListener(
        groupId = "ordered",
        topics = {"${topic}", "${topic}-broken"})
    void json(ConsumerRecord<String, Payment> record) {
      seen.ordered.add(handled(record));
    }

    @OrderedRetry
    @KafkaListener(
        groupId = "ordered-text",
        topics = "${topic}-text",
        properties = "value.deserializer=org.apache.kafka.common.serialization.StringDeserializer")
    void text(ConsumerRecord<String, String> record) {
      seen.ordered.add(handled(record));
    }

    @KafkaListener(groupId = "plain", topics = "${topic}")
    void plain(ConsumerRecord<String, Payment> record) {
      seen.plain.add(handled(record));
    }

    private static Handled handled(ConsumerRecord<?, ?> record) {
      var headers = List.of(record.headers().toArray());
      return new Handled(record.topic(), record.key(), record.value(), headers);
    }
  }
}
