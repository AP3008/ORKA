package io.github.ap3008.orka.demo;

import io.github.ap3008.orka.core.testing.TestVersions;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Starts Kafka and PostgreSQL and points the demo app at them. */
@TestConfiguration(proxyBeanMethods = false)
class Containers {

  @Bean
  @ServiceConnection
  KafkaContainer kafka() {
    return new KafkaContainer("apache/kafka:4.4.0");
  }

  @Bean
  @ServiceConnection
  PostgreSQLContainer postgres() {
    return TestVersions.postgres();
  }
}
