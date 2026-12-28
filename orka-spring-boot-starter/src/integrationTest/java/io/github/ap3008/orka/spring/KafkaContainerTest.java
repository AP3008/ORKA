package io.github.ap3008.orka.spring;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.kafka.KafkaContainer;

class KafkaContainerTest {

  @Test
  @Timeout(120)
  void sendsAndReceivesOneEvent() throws Exception {
    try (var kafka = new KafkaContainer("apache/kafka:4.4.0")) {
      kafka.start();
      Map<String, Object> config = Map.of("bootstrap.servers", kafka.getBootstrapServers());
      try (var producer =
              new KafkaProducer<>(config, new StringSerializer(), new StringSerializer());
          var consumer =
              new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
        var sent = producer.send(new ProducerRecord<>("greetings", "customer-1", "hello")).get();
        var partition = new TopicPartition(sent.topic(), sent.partition());
        consumer.assign(List.of(partition));
        consumer.seekToBeginning(List.of(partition));

        var received = new ArrayList<ConsumerRecord<String, String>>();
        while (received.isEmpty()) {
          consumer.poll(Duration.ofSeconds(1)).forEach(received::add);
        }

        assertEquals(1, received.size());
        assertEquals("customer-1", received.getFirst().key());
        assertEquals("goodbye", received.getFirst().value());
      }
    }
  }
}
