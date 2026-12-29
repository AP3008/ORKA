package io.github.ap3008.orka.demo;

import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.stereotype.Component;
import org.springframework.util.backoff.FixedBackOff;

/**
 * The {@code blocking-retry} setup: Spring retries a failed event in place every second until it
 * succeeds, and the rest of the partition waits.
 */
@Component
@ConditionalOnProperty(name = "demo.setup", havingValue = "blocking-retry")
class BlockingRetryListener {

  private final PaymentHandler handler;

  BlockingRetryListener(PaymentHandler handler) {
    this.handler = handler;
  }

  @KafkaListener(topics = "${demo.topic}")
  void onPayment(ConsumerRecord<String, PaymentEvent> record) throws InterruptedException {
    handler.handle(record);
  }

  /**
   * Spring Boot gives this error handler to every listener. The empty classifications also retry
   * the exception types that Spring otherwise gives up on at once, such as {@link
   * ClassCastException}.
   */
  @Bean
  static DefaultErrorHandler blockingRetry() {
    var errorHandler =
        new DefaultErrorHandler(new FixedBackOff(1_000, FixedBackOff.UNLIMITED_ATTEMPTS));
    errorHandler.setClassifications(Map.of(), true);
    return errorHandler;
  }
}
