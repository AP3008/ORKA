package com.example.deposits;

import io.github.ap3008.orka.spring.OrderedRetry;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Handles every event. Sam's deposit fails twice and then works. */
@Component
class AccountListener {

  private static final Logger LOG = LoggerFactory.getLogger(AccountListener.class);

  private final AtomicInteger failuresLeft = new AtomicInteger(2);

  @OrderedRetry
  @KafkaListener(topics = "accounts")
  void handle(ConsumerRecord<String, String> event) {
    if (event.key().equals("Sam")
        && event.value().equals("deposit")
        && failuresLeft.getAndDecrement() > 0) {
      log(event, "failed");
      throw new IllegalStateException("The bank doesn't answer");
    }
    log(event, "worked");
  }

  private static void log(ConsumerRecord<String, String> event, String result) {
    LOG.info(
        "Partition {}, offset {}: {}'s {} {}",
        event.partition(),
        event.offset(),
        event.key(),
        event.value(),
        result);
  }
}
