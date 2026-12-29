package io.github.ap3008.orka.spring.internal;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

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
}
