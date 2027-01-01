package com.example.deposits;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Runs the app with a real Kafka and PostgreSQL, and reads the story from its log. */
@ExtendWith(OutputCaptureExtension.class)
@SpringBootTest
class DepositsTest {

  /**
   * Sam's events stay in order, and Priya isn't delayed: her deposit was sent after Sam's, to the
   * same partition, but works before his does.
   */
  @Test
  void samsEventsStayInOrderAndPriyaIsNotDelayed(CapturedOutput log) {
    await()
        .atMost(Duration.ofMinutes(1))
        .untilAsserted(() -> assertThat(story(log)).contains("offset 2: Sam's withdrawal worked"));

    var story = story(log);
    assertThat(story)
        .containsExactlyInAnyOrder(
            "offset 0: Sam's deposit failed",
            "offset 1: Priya's deposit worked",
            "offset 0: Sam's deposit failed",
            "offset 0: Sam's deposit worked",
            "offset 2: Sam's withdrawal worked")
        .containsSubsequence(
            "offset 0: Sam's deposit failed",
            "offset 0: Sam's deposit failed",
            "offset 0: Sam's deposit worked",
            "offset 2: Sam's withdrawal worked")
        .containsSubsequence("offset 1: Priya's deposit worked", "offset 0: Sam's deposit worked");
  }

  private static List<String> story(CapturedOutput log) {
    return log.getOut()
        .lines()
        .filter(line -> line.contains("Partition 0, "))
        .map(line -> line.substring(line.indexOf("offset ")))
        .toList();
  }

  @TestConfiguration(proxyBeanMethods = false)
  static class Containers {

    @Bean
    @ServiceConnection
    KafkaContainer kafka() {
      return new KafkaContainer("apache/kafka:4.4.0");
    }

    @Bean
    @ServiceConnection
    PostgreSQLContainer postgres() {
      return new PostgreSQLContainer("postgres:18");
    }
  }
}
