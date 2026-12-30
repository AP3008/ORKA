package io.github.ap3008.orka.demo;

import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.stereotype.Component;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * The {@code blocking-retry} setup: Spring retries a failed event in place, by default every second
 * until it succeeds, and the rest of the partition waits.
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
   * Spring Boot gives this error handler to every listener.
   *
   * @param maxRetries how many runs may follow the first, or {@link Long#MAX_VALUE} for no limit
   * @param delay the milliseconds before the first retry
   * @param multiplier how much longer each further delay is, or 1 for a fixed delay
   * @param maxDelay the longest delay in milliseconds
   * @param everyException whether to also retry the exception types that Spring otherwise gives up
   *     on at once, such as {@link ClassCastException}
   */
  @Bean
  static DefaultErrorHandler blockingRetry(
      @Value("${demo.blocking-retry.max-retries}") long maxRetries,
      @Value("${demo.blocking-retry.delay}") long delay,
      @Value("${demo.blocking-retry.multiplier}") double multiplier,
      @Value("${demo.blocking-retry.max-delay}") long maxDelay,
      @Value("${demo.blocking-retry.every-exception}") boolean everyException) {
    var backOff = new ExponentialBackOff(delay, multiplier);
    backOff.setMaxInterval(maxDelay);
    backOff.setMaxAttempts(maxRetries);
    var errorHandler = new DefaultErrorHandler(backOff);
    if (everyException) {
      errorHandler.setClassifications(Map.of(), true);
    }
    return errorHandler;
  }
}
