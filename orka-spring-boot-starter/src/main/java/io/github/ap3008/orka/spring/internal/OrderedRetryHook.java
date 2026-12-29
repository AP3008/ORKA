package io.github.ap3008.orka.spring.internal;

import io.github.ap3008.orka.spring.OrderedRetry;
import java.lang.reflect.AnnotatedElement;
import java.lang.reflect.Method;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.core.MethodIntrospector;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.kafka.annotation.KafkaListenerAnnotationBeanPostProcessor.AnnotationEnhancer;
import org.springframework.kafka.config.ContainerPostProcessor;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.retrytopic.RetryTopicConfiguration;
import org.springframework.util.ReflectionUtils;

/**
 * Finds every {@link OrderedRetry} method and puts ORKA around its listener, unless {@link
 * UnsupportedSettings} refuses it.
 */
final class OrderedRetryHook
    implements AnnotationEnhancer, BeanPostProcessor, Ordered, SmartInitializingSingleton {

  static final String BEAN_NAME = "orkaOrderedRetryHook";

  private final ObjectProvider<KafkaListenerEndpointRegistry> registries;
  private final ObjectProvider<RetryTopicConfiguration> retryTopics;
  private final Set<Class<?>> checkedClasses = ConcurrentHashMap.newKeySet();
  private final CopyOnWriteArrayList<Method> methods = new CopyOnWriteArrayList<>();
  private final Map<Object, Method> unconnected = new ConcurrentHashMap<>();

  OrderedRetryHook(
      ObjectProvider<KafkaListenerEndpointRegistry> registries,
      ObjectProvider<RetryTopicConfiguration> retryTopics) {
    this.registries = registries;
    this.retryTopics = retryTopics;
  }

  /** Right before Spring Kafka, which may start the listeners of a lazy bean at once. */
  @Override
  public int getOrder() {
    return LOWEST_PRECEDENCE - 1;
  }

  /** Looks at every bean, because nothing else would notice a method that isn't a listener. */
  @Override
  public Object postProcessAfterInitialization(Object bean, String beanName) {
    var beanClass = AopUtils.getTargetClass(bean);
    if (!checkedClasses.contains(beanClass)) {
      MethodIntrospector.selectMethods(
              beanClass, (ReflectionUtils.MethodFilter) OrderedRetryHook::hasOrderedRetry)
          .forEach(method -> UnsupportedSettings.checkMethod(method, beanClass));
      checkedClasses.add(beanClass);
    }
    return bean;
  }

  private static boolean hasOrderedRetry(Method method) {
    return AnnotatedElementUtils.hasAnnotation(method, OrderedRetry.class);
  }

  /**
   * Makes Spring call {@link #connect} for this listener. A container doesn't know its method, so
   * the expression passes it along.
   */
  @Override
  public Map<String, Object> apply(Map<String, Object> attributes, AnnotatedElement element) {
    if (element instanceof Method method && hasOrderedRetry(method)) {
      methods.addIfAbsent(method);
      var existing =
          attributes.put(
              "containerPostProcessor",
              "#{@%s.connect(%d)}".formatted(BEAN_NAME, methods.indexOf(method)));
      if (!"".equals(existing)) {
        throw UnsupportedSettings.unsupported(
            method,
            "a containerPostProcessor of its own",
            "Remove it from @KafkaListener, because ORKA needs that hook.");
      }
    }
    return attributes;
  }

  /** Called by Spring once per listener, before its container exists. */
  public ContainerPostProcessor<Object, Object, AbstractMessageListenerContainer<Object, Object>>
      connect(int index) {
    var method = methods.get(index);
    var listener = new Object();
    unconnected.put(listener, method);
    return container -> {
      unconnected.remove(listener);
      UnsupportedSettings.checkContainer(method, container, registries, retryTopics);
      OrderedRetryListener.wrap(container, UnsupportedSettings.name(method));
    };
  }

  /**
   * Spring has created every container by now, but started none. The containers of a share group
   * have no hook, so those listeners are still unconnected.
   */
  @Override
  public void afterSingletonsInstantiated() {
    if (!unconnected.isEmpty()) {
      throw UnsupportedSettings.unsupported(
          unconnected.values().iterator().next(),
          "a share group",
          "Use a ConcurrentKafkaListenerContainerFactory as its containerFactory.");
    }
  }
}
