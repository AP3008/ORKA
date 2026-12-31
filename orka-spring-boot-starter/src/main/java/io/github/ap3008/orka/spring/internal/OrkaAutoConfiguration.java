package io.github.ap3008.orka.spring.internal;

import io.github.ap3008.orka.spring.OrderedRetry;
import io.github.ap3008.orka.spring.OrkaOperations;
import java.util.concurrent.Executors;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Role;
import org.springframework.kafka.annotation.KafkaListenerAnnotationBeanPostProcessor;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.retrytopic.RetryTopicConfiguration;
import org.springframework.util.ClassUtils;

/** Puts ORKA around every {@code @KafkaListener} method that also has {@link OrderedRetry}. */
@AutoConfiguration(
    afterName = "org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration")
@ConditionalOnClass(KafkaListenerAnnotationBeanPostProcessor.class)
@ConditionalOnBean(KafkaListenerAnnotationBeanPostProcessor.class)
@EnableConfigurationProperties(OrkaProperties.class)
class OrkaAutoConfiguration {

  /** Spring needs this bean early; the role keeps it from warning about that. */
  @Bean(OrderedRetryHook.BEAN_NAME)
  @Role(BeanDefinition.ROLE_INFRASTRUCTURE)
  static OrderedRetryHook orkaOrderedRetryHook(
      ConfigurableBeanFactory beans,
      ObjectProvider<KafkaListenerEndpointRegistry> registries,
      ObjectProvider<RetryTopicConfiguration> retryTopics,
      ObjectProvider<OrkaDatabase> database,
      ObjectProvider<WorkerLifecycle> workers) {
    return new OrderedRetryHook(beans, registries, retryTopics, database, workers);
  }

  @Bean
  static WorkerLifecycle orkaInternalWorkerLifecycle(
      ObjectProvider<KafkaListenerEndpointRegistry> registries,
      OrkaDatabase database,
      OrkaProperties properties) {
    return new WorkerLifecycle(
        registries,
        () ->
            new SkippedCleanUp(
                database.store(),
                properties.skippedRetention(),
                Executors.newSingleThreadScheduledExecutor(
                    RetryWorkers.daemons("orka-clean-up-"))));
  }

  @Bean
  static OrkaMetrics orkaMetrics(ListableBeanFactory beans) {
    if (ClassUtils.isPresent(
        "io.micrometer.core.instrument.MeterRegistry", OrkaMetrics.class.getClassLoader())) {
      return MicrometerMetrics.create(beans);
    }
    return new OrkaMetrics();
  }

  @Bean
  static OrkaDatabase orkaInternalDatabase(ListableBeanFactory beans, OrkaProperties properties) {
    return new OrkaDatabase(beans, properties.migrate());
  }

  @Bean
  static OrkaOperations orkaOperations(OrkaDatabase database) {
    return new StoreOperations(database::store);
  }

  @Bean
  static UncoveredHoldsWarning orkaUncoveredHoldsWarning(
      ApplicationContext app,
      OrkaDatabase database,
      ObjectProvider<KafkaListenerEndpointRegistry> registries) {
    return new UncoveredHoldsWarning(app, database, registries);
  }

  @Bean
  static ConsumerFactoryDecorator orkaConsumerFactoryDecorator() {
    return new ConsumerFactoryDecorator();
  }
}
