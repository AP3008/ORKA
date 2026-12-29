package io.github.ap3008.orka.demo;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

/** A small app that tests and benchmarks drive to exercise ORKA. Not a payments product. */
@SpringBootApplication
public class DemoApplication {

  public static void main(String[] args) {
    SpringApplication.run(DemoApplication.class, args);
  }

  @Bean
  NewTopic paymentsTopic(
      @Value("${demo.topic}") String topic, @Value("${demo.partitions}") int partitions) {
    return new NewTopic(topic, partitions, (short) 1);
  }
}
