package io.github.ap3008.orka.demo;

import io.github.ap3008.orka.spring.OrderedRetry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** The {@code orka} setup: failed events are held and retried in order. */
@Component
@ConditionalOnProperty(name = "demo.setup", havingValue = "orka")
class OrkaListener {

  private final PaymentHandler handler;

  OrkaListener(PaymentHandler handler) {
    this.handler = handler;
  }

  @OrderedRetry(maxHeldPerPartition = "${demo.orka.max-held-per-partition:10000}")
  @KafkaListener(topics = "${demo.topic}")
  void onPayment(ConsumerRecord<String, PaymentEvent> record) throws InterruptedException {
    handler.handle(record);
  }
}
