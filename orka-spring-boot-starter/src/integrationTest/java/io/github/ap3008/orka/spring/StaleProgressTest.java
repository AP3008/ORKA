package io.github.ap3008.orka.spring;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.kafka.KafkaContainer;

/** What ORKA relies on in Kafka to tell a replay from an instance that woke up late (ADR 0009). */
class StaleProgressTest {

  private static final TopicPartition PARTITION = new TopicPartition("payments", 0);
  private static final ConsumerRebalanceListener LISTENER =
      new ConsumerRebalanceListener() {
        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {}

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {}
      };

  @ParameterizedTest
  @ValueSource(strings = {"classic", "consumer"})
  @Timeout(180)
  void g5ConsumerThatLostItsPartitionCannotMoveProgressBack(String protocol) throws Exception {
    try (var kafka = new KafkaContainer("apache/kafka:4.4.0")) {
      kafka.start();
      var servers = kafka.getBootstrapServers();
      try (var producer =
          new KafkaProducer<>(
              Map.of("bootstrap.servers", servers),
              new StringSerializer(),
              new StringSerializer())) {
        producer.send(new ProducerRecord<>("payments", "customer-1", "hello")).get();
      }
      try (var stalled = consumer(servers, protocol);
          var owner = consumer(servers, protocol)) {
        pollUntilAssigned(stalled);
        stalled.commitSync(Map.of(PARTITION, new OffsetAndMetadata(0)));
        pollUntilAssigned(owner);
        owner.commitSync(Map.of(PARTITION, new OffsetAndMetadata(1)));

        assertThrows(
            CommitFailedException.class,
            () -> stalled.commitSync(Map.of(PARTITION, new OffsetAndMetadata(0))));

        assertEquals(1, stalled.committed(Set.of(PARTITION)).get(PARTITION).offset());
      }
    }
  }

  private static KafkaConsumer<String, String> consumer(String servers, String protocol) {
    var consumer =
        new KafkaConsumer<>(
            Map.<String, Object>of(
                "bootstrap.servers", servers,
                "group.id", "group",
                "group.protocol", protocol,
                "auto.offset.reset", "earliest",
                "enable.auto.commit", "false",
                "max.poll.interval.ms", "6000"),
            new StringDeserializer(),
            new StringDeserializer());
    consumer.subscribe(List.of("payments"), LISTENER);
    return consumer;
  }

  private static void pollUntilAssigned(KafkaConsumer<String, String> consumer) {
    while (consumer.assignment().isEmpty()) {
      consumer.poll(Duration.ofMillis(100));
    }
  }
}
