package io.github.ap3008.orka.demo;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * The {@code plain} setup: a listener with no error handling of its own. Every setup is a listener
 * like this one, switched on by its own value of {@code demo.setup}.
 */
@Component
@ConditionalOnProperty(name = "demo.setup", havingValue = "plain")
class PlainListener {

  private final PaymentHandler handler;

  PlainListener(PaymentHandler handler) {
    this.handler = handler;
  }

  @KafkaListener(topics = "${demo.topic}")
  void onPayment(ConsumerRecord<String, PaymentEvent> record) throws InterruptedException {
    handler.handle(record);
  }
}
