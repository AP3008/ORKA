package io.github.ap3008.orka.spring.internal;

import io.github.ap3008.orka.spring.OrderedRetry;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Role;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.kafka.annotation.KafkaListenerAnnotationBeanPostProcessor;
import org.springframework.kafka.annotation.KafkaListenerAnnotationBeanPostProcessor.AnnotationEnhancer;
import org.springframework.kafka.config.ContainerPostProcessor;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.util.Assert;

/** Puts ORKA around every {@code @KafkaListener} method that also has {@link OrderedRetry}. */
@AutoConfiguration(
    afterName = "org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration")
@ConditionalOnClass(KafkaListenerAnnotationBeanPostProcessor.class)
@ConditionalOnBean(KafkaListenerAnnotationBeanPostProcessor.class)
class OrkaAutoConfiguration {

  private static final String CONTAINER_POST_PROCESSOR = "orkaContainerPostProcessor";

  /** Spring needs this bean early; the role keeps it from warning about that. */
  @Bean
  @Role(BeanDefinition.ROLE_INFRASTRUCTURE)
  static AnnotationEnhancer orkaAnnotationEnhancer() {
    return (attributes, element) -> {
      if (AnnotatedElementUtils.hasAnnotation(element, OrderedRetry.class)) {
        var existing = attributes.put("containerPostProcessor", CONTAINER_POST_PROCESSOR);
        Assert.state(
            "".equals(existing),
            () ->
                "@OrderedRetry needs the containerPostProcessor of @KafkaListener, but %s sets its own. Remove one of the two."
                    .formatted(element));
      }
      return attributes;
    };
  }

  @Bean(CONTAINER_POST_PROCESSOR)
  static ContainerPostProcessor<Object, Object, AbstractMessageListenerContainer<Object, Object>>
      orkaContainerPostProcessor() {
    return OrderedRetryListener::wrap;
  }

  @Bean
  static ConsumerFactoryDecorator orkaConsumerFactoryDecorator() {
    return new ConsumerFactoryDecorator();
  }
}
