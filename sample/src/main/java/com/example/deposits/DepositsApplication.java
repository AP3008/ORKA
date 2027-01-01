package com.example.deposits;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaTemplate;

/** Sends three events to Kafka when it starts, and {@link AccountListener} handles them. */
@SpringBootApplication
public class DepositsApplication {

  public static void main(String[] args) {
    SpringApplication.run(DepositsApplication.class, args);
  }

  /** One partition, so that Priya's event is right behind Sam's. */
  @Bean
  NewTopic accountsTopic() {
    return new NewTopic("accounts", 1, (short) 1);
  }

  /** The key says whose event it is. ORKA keeps events with the same key in order. */
  @Bean
  ApplicationRunner sendEvents(KafkaTemplate<String, String> kafka) {
    return args -> {
      kafka.send("accounts", "Sam", "deposit");
      kafka.send("accounts", "Priya", "deposit");
      kafka.send("accounts", "Sam", "withdrawal");
    };
  }
}
