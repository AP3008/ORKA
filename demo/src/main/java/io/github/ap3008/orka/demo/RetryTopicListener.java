package io.github.ap3008.orka.demo;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.EnableKafkaRetryTopic;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.stereotype.Component;

/**
 * The {@code retry-topic} setup: Spring's retry topics with growing waits of 1, 2, 4, 8, 16, 32 and
 * 60 seconds. The seven retries span 123 seconds, so they outlast a failure of 60 seconds.
 */
@Component
@ConditionalOnProperty(name = "demo.setup", havingValue = "retry-topic")
@EnableKafkaRetryTopic
@EnableScheduling
class RetryTopicListener {

  private final PaymentHandler handler;

  RetryTopicListener(PaymentHandler handler) {
    this.handler = handler;
  }

  @RetryableTopic(
      attempts = "8",
      backOff = @BackOff(delay = 1_000, multiplier = 2, maxDelay = 60_000),
      numPartitions = "${demo.partitions}")
  @KafkaListener(topics = "${demo.topic}")
  void onPayment(ConsumerRecord<String, PaymentEvent> record) throws InterruptedException {
    handler.handle(record);
  }
}
