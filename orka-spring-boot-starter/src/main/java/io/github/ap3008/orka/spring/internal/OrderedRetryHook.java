package io.github.ap3008.orka.spring.internal;

import io.github.ap3008.orka.spring.OrderedRetry;
import java.lang.reflect.AnnotatedElement;
import java.lang.reflect.Method;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.commons.logging.LogFactory;
import org.jspecify.annotations.Nullable;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.core.MethodIntrospector;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.annotation.KafkaListenerAnnotationBeanPostProcessor.AnnotationEnhancer;
import org.springframework.kafka.config.ContainerPostProcessor;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.kafka.retrytopic.RetryTopicConfiguration;
import org.springframework.util.ReflectionUtils;

/**
 * Finds every {@link OrderedRetry} method and puts ORKA around its listener, unless {@link
 * UnsupportedSettings} refuses it.
 */
final class OrderedRetryHook
    implements AnnotationEnhancer, BeanPostProcessor, Ordered, SmartInitializingSingleton {

  private static final LogAccessor LOG = new LogAccessor(LogFactory.getLog(OrderedRetryHook.class));

  static final String BEAN_NAME = "orkaOrderedRetryHook";

  private final ConfigurableBeanFactory beans;
  private final ObjectProvider<KafkaListenerEndpointRegistry> registries;
  private final ObjectProvider<RetryTopicConfiguration> retryTopics;
  private final ObjectProvider<OrkaDatabase> database;
  private final ObjectProvider<WorkerLifecycle> workers;
  private final Set<Class<?>> checkedClasses = ConcurrentHashMap.newKeySet();
  private final CopyOnWriteArrayList<Method> methods = new CopyOnWriteArrayList<>();
  private final Set<Method> unhooked = ConcurrentHashMap.newKeySet();
  private final Map<Object, Method> unconnected = new ConcurrentHashMap<>();

  OrderedRetryHook(
      ConfigurableBeanFactory beans,
      ObjectProvider<KafkaListenerEndpointRegistry> registries,
      ObjectProvider<RetryTopicConfiguration> retryTopics,
      ObjectProvider<OrkaDatabase> database,
      ObjectProvider<WorkerLifecycle> workers) {
    this.beans = beans;
    this.registries = registries;
    this.retryTopics = retryTopics;
    this.database = database;
    this.workers = workers;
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
          .forEach(method -> {
            UnsupportedSettings.checkMethod(method, beanClass);
            unhooked.add(method);
          });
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
        throw otherPostProcessor(method);
      }
    }
    return attributes;
  }

  private static IllegalStateException otherPostProcessor(Method method) {
    return UnsupportedSettings.unsupported(
        method,
        "another containerPostProcessor",
        "Remove it from @KafkaListener or from your AnnotationEnhancer, because ORKA needs that hook.");
  }

  /**
   * Called by Spring once per listener, before its container exists. Spring calls the result before
   * the container can start, so ORKA's tables exist by then.
   */
  public ContainerPostProcessor<Object, Object, AbstractMessageListenerContainer<Object, Object>>
      connect(int index) {
    var method = methods.get(index);
    var listener = new Object();
    unhooked.remove(method);
    unconnected.put(listener, method);
    return container -> {
      unconnected.remove(listener);
      UnsupportedSettings.checkContainer(method, container, registries, retryTopics);
      warnAboutInterceptor(method, container.getRecordInterceptor());
      var settings = ListenerSettings.read(method, beans::resolveEmbeddedValue);
      var store = database.getObject().store();
      var wrapped =
          OrderedRetryListener.wrap(
              container, UnsupportedSettings.name(method), store, settings.retries());
      var metrics = beans.getBean(OrkaMetrics.class);
      String group = Objects.requireNonNull(container.getGroupId());
      for (String topic : Objects.requireNonNull(container.getContainerProperties().getTopics())) {
        metrics.register(group, topic, settings.retries().maxHeldPerPartition(), store);
      }
      wrapped.fallback.watch((topic, stopped) -> metrics.fallback(group, topic, stopped));
      workers.getObject().add(() -> new RetryWorkers<>(container, wrapped, store, settings));
    };
  }

  private static void warnAboutInterceptor(
      Method method, @Nullable RecordInterceptor<?, ?> interceptor) {
    if (interceptor != null) {
      LOG.warn(() ->
          "The record interceptor %s doesn't run when ORKA retries a held event for @OrderedRetry on %s. It runs only when Kafka delivers the event."
              .formatted(interceptor.getClass().getName(), UnsupportedSettings.name(method)));
    }
  }

  /**
   * Spring has created every container by now, but started none. A method is still unhooked if
   * another enhancer replaced ORKA's hook. A listener is still unconnected if its container factory
   * never called the hook, like the one for share groups.
   */
  @Override
  public void afterSingletonsInstantiated() {
    if (!unhooked.isEmpty()) {
      throw otherPostProcessor(unhooked.iterator().next());
    }
    if (!unconnected.isEmpty()) {
      throw UnsupportedSettings.unsupported(
          unconnected.values().iterator().next(),
          "a share group, or another container factory that ignores containerPostProcessor",
          "Use a ConcurrentKafkaListenerContainerFactory as its containerFactory.");
    }
  }
}
