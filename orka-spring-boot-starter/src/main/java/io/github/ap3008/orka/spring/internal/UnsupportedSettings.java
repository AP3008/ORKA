package io.github.ap3008.orka.spring.internal;

import java.lang.annotation.Annotation;
import java.lang.reflect.AnnotatedElement;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Future;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.jspecify.annotations.Nullable;
import org.springframework.aop.framework.AopProxyUtils;
import org.springframework.beans.DirectFieldAccessor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.KafkaListeners;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.listener.BatchMessageListener;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.retrytopic.RetryTopicConfiguration;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.scheduling.annotation.Async;
import org.springframework.util.ClassUtils;

/**
 * The setups that ORKA refuses, because they could break a guarantee without anyone noticing. Two
 * more show only while connecting a listener, so {@link OrderedRetryHook} refuses them.
 */
final class UnsupportedSettings {

  private UnsupportedSettings() {}

  /** Checks what is visible before Spring has read any setting. */
  static void checkMethod(Method method, Class<?> beanClass) {
    if (hasAnnotation(method, KafkaHandler.class)) {
      throw unsupported(
          method, "@KafkaHandler", "Put @KafkaListener on the method instead of on its class.");
    }
    if (!hasAnnotation(method, KafkaListener.class)
        && !hasAnnotation(method, KafkaListeners.class)) {
      throw unsupported(
          method,
          "a method without @KafkaListener",
          "Add @KafkaListener to the method, or remove @OrderedRetry.");
    }
    if (hasAnnotation(method, RetryableTopic.class)) {
      throw unsupported(method, "@RetryableTopic", "Remove one of the two.");
    }
    if (hasAnnotation(method, Async.class)
        || hasAnnotation(beanClass, Async.class)
        || returnsBeforeItsResult(method)) {
      throw unsupported(
          method,
          "an async method",
          "Finish the work inside the method: return void, without @Async.");
    }
    if (hasAnnotation(method, SendTo.class) || KafkaUtils.returnTypeMessageOrCollectionOf(method)) {
      throw unsupported(
          method,
          "@SendTo or a returned Message",
          "Return void, and send the reply with a KafkaTemplate.");
    }
    if (Stream.of(method.getParameterTypes())
        .anyMatch(type ->
            Consumer.class.isAssignableFrom(type) || Acknowledgment.class.isAssignableFrom(type))) {
      throw unsupported(
          method,
          "a Consumer or Acknowledgment parameter",
          "Remove it, because ORKA saves progress itself.");
    }
    if (ConsumerSeekAware.class.isAssignableFrom(beanClass)) {
      throw unsupported(
          method,
          "a bean that is ConsumerSeekAware",
          "Move the method to a bean that isn't, because seeking moves progress.");
    }
  }

  private static boolean hasAnnotation(AnnotatedElement element, Class<? extends Annotation> type) {
    return AnnotatedElementUtils.hasAnnotation(element, type);
  }

  /** Goes by name for Reactor and Kotlin, which an application may not have. */
  private static boolean returnsBeforeItsResult(Method method) {
    var result = method.getReturnType();
    var parameters = method.getParameterTypes();
    var classLoader = method.getDeclaringClass().getClassLoader();
    var publisher = "org.reactivestreams.Publisher";
    return Future.class.isAssignableFrom(result)
        || CompletionStage.class.isAssignableFrom(result)
        || (ClassUtils.isPresent(publisher, classLoader)
            && ClassUtils.resolveClassName(publisher, classLoader).isAssignableFrom(result))
        || (parameters.length > 0
            && parameters[parameters.length - 1]
                .getName()
                .equals("kotlin.coroutines.Continuation"));
  }

  /**
   * Checks the settings the container will really use. By now Spring has merged those of the
   * annotation, the container factory and the application, and resolved every expression.
   */
  @SuppressWarnings("removal")
  static void checkContainer(
      Method method,
      AbstractMessageListenerContainer<?, ?> container,
      ObjectProvider<KafkaListenerEndpointRegistry> registries,
      ObjectProvider<RetryTopicConfiguration> retryTopics) {
    var settings = container.getContainerProperties();
    if (settings.getMessageListener() instanceof BatchMessageListener) {
      throw unsupported(
          method,
          "a batch listener",
          "Take one event at a time: set batch = \"false\" on @KafkaListener.");
    }
    var ackMode = settings.getAckMode();
    if (ackMode != AckMode.RECORD && ackMode != AckMode.BATCH) {
      throw unsupported(
          method, "acknowledgement mode " + ackMode, "Set ackMode to RECORD or BATCH.");
    }
    if (settings.getKafkaAwareTransactionManager() != null
        || settings.getTransactionManager() != null) {
      throw unsupported(
          method,
          "transactions on the listener container",
          "Use a container factory without a transaction manager.");
    }
    var topics = settings.getTopics();
    if (topics == null) {
      throw unsupported(
          method, "topicPattern or topicPartitions", "Name the topics in topics instead.");
    }
    if (retryTopics.stream().anyMatch(retry -> retry.hasConfigurationForTopics(topics))) {
      throw unsupported(
          method,
          "a RetryTopicConfiguration for its topic",
          "Exclude the topic there, because ORKA already retries its events.");
    }
    checkConsumer(method, settings.getKafkaConsumerProperties(), container);
    checkGroup(method, container.getGroupId(), List.of(topics), registries);
  }

  /** The container has no getter for its factory, which is ORKA's proxy around the real one. */
  private static void checkConsumer(
      Method method, Properties overrides, AbstractMessageListenerContainer<?, ?> container) {
    var proxy = new DirectFieldAccessor(container).getPropertyValue("consumerFactory");
    var original = AopProxyUtils.getSingletonTarget(Objects.requireNonNull(proxy));
    if (!(original instanceof DefaultKafkaConsumerFactory<?, ?> factory)
        || factory.getClass() != DefaultKafkaConsumerFactory.class) {
      throw unsupported(
          method,
          "consumer factory " + (original == null ? proxy : original).getClass().getName(),
          "Use a DefaultKafkaConsumerFactory, not a subclass, in a container factory that is a Spring bean.");
    }
    var name = ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG;
    Object autoCommit = overrides.getProperty(name);
    if (autoCommit == null) {
      autoCommit = overrides.getOrDefault(name, factory.getConfigurationProperties().get(name));
    }
    if (autoCommit != null && Boolean.parseBoolean(autoCommit.toString().trim())) {
      throw unsupported(method, "enable.auto.commit=true", "Remove it or set it to false.");
    }
  }

  private static void checkGroup(
      Method method,
      @Nullable String group,
      List<String> topics,
      ObjectProvider<KafkaListenerEndpointRegistry> registries) {
    if (group == null || group.isBlank()) {
      throw unsupported(
          method, "a listener without a consumer group", "Set groupId on @KafkaListener.");
    }
    for (var other :
        registries.stream().flatMap(all -> all.getListenerContainers().stream()).toList()) {
      if (!(other instanceof AbstractMessageListenerContainer<?, ?> container)
          || !group.equals(container.getGroupId())) {
        continue;
      }
      var settings = container.getContainerProperties();
      var otherMethod =
          settings.getKafkaConsumerProperties().getProperty(ConsumerFactoryDecorator.MARKER);
      var shared = Objects.requireNonNullElse(settings.getTopics(), new String[0]);
      for (var topic : shared) {
        if (otherMethod != null && topics.contains(topic)) {
          throw unsupported(
              method,
              "consumer group %s and topic %s, which %s already uses"
                  .formatted(group, topic, otherMethod),
              "Give one of the two another groupId.");
        }
      }
    }
  }

  static IllegalStateException unsupported(Method method, String setting, String advice) {
    return new IllegalStateException(
        "@OrderedRetry on %s doesn't support %s. %s".formatted(name(method), setting, advice));
  }

  static String name(Method method) {
    return ClassUtils.getQualifiedMethodName(method);
  }
}
