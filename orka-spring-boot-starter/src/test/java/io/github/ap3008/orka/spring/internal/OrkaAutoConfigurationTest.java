package io.github.ap3008.orka.spring.internal;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.ap3008.orka.spring.OrderedRetry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.annotation.KafkaListener;

class OrkaAutoConfigurationTest {

  private final ApplicationContextRunner app =
      new ApplicationContextRunner()
          .withConfiguration(AutoConfigurations.of(OrkaAutoConfiguration.class));

  @Test
  void backsOffWithoutSpringKafka() {
    app.withClassLoader(new FilteredClassLoader("org.springframework.kafka"))
        .run(context -> assertThat(context).doesNotHaveBean(OrkaAutoConfiguration.class));
  }

  @Test
  void backsOffWhenKafkaListenersAreNotEnabled() {
    app.run(context -> assertThat(context).doesNotHaveBean(OrkaAutoConfiguration.class));
  }

  @Test
  void refusesToReplaceTheContainerPostProcessorOfAListener() {
    app.withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
        .withBean(ListenerWithItsOwnPostProcessor.class)
        .run(context ->
            assertThat(context)
                .getFailure()
                .rootCause()
                .hasMessageContaining("containerPostProcessor")
                .hasMessageContaining("ListenerWithItsOwnPostProcessor.handle"));
  }

  static class ListenerWithItsOwnPostProcessor {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "test", containerPostProcessor = "custom")
    void handle(String event) {}
  }
}
