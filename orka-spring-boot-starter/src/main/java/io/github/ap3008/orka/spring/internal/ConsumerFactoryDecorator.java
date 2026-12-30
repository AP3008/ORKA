package io.github.ap3008.orka.spring.internal;

import java.lang.reflect.Modifier;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import org.aopalliance.intercept.MethodInterceptor;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.jspecify.annotations.Nullable;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.beans.DirectFieldAccessor;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.kafka.config.AbstractKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.util.ReflectionUtils;

/**
 * Puts a proxy around the consumer factory of every listener container factory. A container marked
 * by {@link OrderedRetryListener} gets a consumer with {@link RawBytesDeserializer}s. Every other
 * call goes to the original factory.
 */
final class ConsumerFactoryDecorator implements BeanPostProcessor {

  /** Marks the consumer properties of an ORKA listener. Its value is the name of the method. */
  static final String MARKER = "orka.ordered-retry";

  @Override
  public Object postProcessAfterInitialization(Object bean, String beanName) {
    if (bean instanceof AbstractKafkaListenerContainerFactory<?, ?, ?> containerFactory) {
      decorate(containerFactory);
    }
    return bean;
  }

  /** A container has no getter for its factory, which is the proxy if this class made one. */
  static Object factoryOf(AbstractMessageListenerContainer<?, ?> container) {
    return Objects.requireNonNull(
        new DirectFieldAccessor(container).getPropertyValue("consumerFactory"));
  }

  @SuppressWarnings("unchecked")
  private static <K, V> void decorate(AbstractKafkaListenerContainerFactory<?, K, V> factory) {
    var original = factory.getConsumerFactory();
    if (original == null) {
      return;
    }
    var proxy = new ProxyFactory(original);
    proxy.setProxyTargetClass(!Modifier.isFinal(original.getClass().getModifiers()));
    proxy.addAdvice(
        (MethodInterceptor)
            call -> {
              var arguments = call.getArguments();
              return call.getMethod().getName().equals("createConsumer")
                      && arguments.length == 4
                      && arguments[3] instanceof Properties properties
                      && properties.containsKey(MARKER)
                  ? createConsumer(
                      original,
                      (String) arguments[0],
                      (String) arguments[1],
                      (String) arguments[2],
                      properties)
                  : call.proceed();
            });
    factory.setConsumerFactory((ConsumerFactory<? super K, ? super V>) proxy.getProxy());
  }

  /**
   * Creates the consumer from a copy of the factory, so that the application's own factory never
   * changes. {@link UnsupportedSettings} has refused subclasses, because a copy would lose their
   * overrides.
   */
  private static <K, V> Consumer<K, V> createConsumer(
      ConsumerFactory<K, V> original,
      @Nullable String groupId,
      @Nullable String clientIdPrefix,
      @Nullable String clientIdSuffix,
      Properties marked) {
    var configs = original.getConfigurationProperties();
    var copy = new DefaultKafkaConsumerFactory<K, V>(configs);
    ReflectionUtils.shallowCopyFieldState(original, copy);
    original.getListeners().forEach(copy::addListener);
    original.getPostProcessors().forEach(copy::addPostProcessor);

    var properties = (Properties) marked.clone();
    properties.remove(MARKER);
    var keyDeserializer = original.getKeyDeserializer();
    if (keyDeserializer == null) {
      wrapClass(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, configs, properties);
    } else {
      copy.setKeyDeserializer(new RawBytesDeserializer<>(keyDeserializer, true));
    }
    var valueDeserializer = original.getValueDeserializer();
    if (valueDeserializer == null) {
      wrapClass(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, configs, properties);
    } else {
      copy.setValueDeserializer(new RawBytesDeserializer<>(valueDeserializer, false));
    }
    return copy.createConsumer(groupId, clientIdPrefix, clientIdSuffix, properties);
  }

  private static void wrapClass(String name, Map<String, Object> configs, Properties properties) {
    var original = properties.getOrDefault(name, configs.get(name));
    if (original != null) {
      properties.put(RawBytesDeserializer.ORIGINAL_PREFIX + name, original);
      properties.put(name, RawBytesDeserializer.class);
    }
  }
}
