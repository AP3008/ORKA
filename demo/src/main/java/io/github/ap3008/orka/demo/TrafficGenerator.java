package io.github.ap3008.orka.demo;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/** Sends events to the demo topic. */
@Component
public class TrafficGenerator {

  /** Header with the scheduled send time, as ISO-8601 text. */
  static final String SCHEDULED_SEND_TIME = "scheduled-send-time";

  private final KafkaTemplate<String, PaymentEvent> kafka;
  private final String topic;

  TrafficGenerator(
      KafkaTemplate<String, PaymentEvent> kafka, @Value("${demo.topic}") String topic) {
    this.kafka = kafka;
    this.topic = topic;
  }

  /**
   * Sends all events of the traffic and returns once Kafka has them. The schedule is fixed at the
   * start: a slow send never moves the scheduled time of later events.
   */
  public void send(Traffic traffic) throws InterruptedException {
    var events = traffic.events();
    var sends = new ArrayList<CompletableFuture<?>>(events.size());
    var start = Instant.now();
    for (int i = 0; i < events.size(); i++) {
      var scheduled = start.plusNanos(i * 1_000_000_000L / traffic.eventsPerSecond());
      Thread.sleep(Duration.between(Instant.now(), scheduled));
      sends.add(send(events.get(i), scheduled));
    }
    CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).join();
  }

  /** Sends one event now. The result completes once Kafka has it. */
  public CompletableFuture<?> send(PaymentEvent event, Instant scheduledSendTime) {
    var record = new ProducerRecord<>(topic, event.customer(), event);
    record.headers().add(SCHEDULED_SEND_TIME, scheduledSendTime.toString().getBytes(UTF_8));
    return kafka.send(record);
  }
}
