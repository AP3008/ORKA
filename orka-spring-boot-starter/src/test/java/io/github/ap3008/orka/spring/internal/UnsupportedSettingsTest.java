package io.github.ap3008.orka.spring.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.ap3008.orka.spring.OrderedRetry;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import kotlin.coroutines.Continuation;
import org.apache.kafka.clients.consumer.Consumer;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.KafkaListenerAnnotationBeanPostProcessor.AnnotationEnhancer;
import org.springframework.kafka.annotation.PartitionOffset;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.ContainerPostProcessor;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.config.ShareKafkaListenerContainerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.DefaultShareConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.retrytopic.RetryTopicConfiguration;
import org.springframework.kafka.retrytopic.RetryTopicConfigurationBuilder;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.transaction.KafkaTransactionManager;
import org.springframework.messaging.Message;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.scheduling.annotation.Async;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** No listener starts by itself here, so every refusal comes before one could read an event. */
class UnsupportedSettingsTest {

  private static final TestDatabase DATABASE = TestDatabase.create();

  private final ApplicationContextRunner app =
      new ApplicationContextRunner()
          .withConfiguration(
              AutoConfigurations.of(
                  DataSourceAutoConfiguration.class,
                  KafkaAutoConfiguration.class,
                  OrkaAutoConfiguration.class))
          .withPropertyValues(DATABASE.settings())
          .withPropertyValues("spring.kafka.listener.auto-startup=false");

  /** G2. */
  @Test
  void refusesABatchListener() {
    assertRefused(app, BatchListener.class, "batch");
    assertRefused(
        app.withPropertyValues("spring.kafka.listener.type=batch"), ValidListener.class, "batch");
  }

  /** ADR 0004. */
  @ParameterizedTest
  @EnumSource(
      names = {"RECORD", "BATCH"},
      mode = EnumSource.Mode.EXCLUDE)
  void refusesEveryOtherAcknowledgementMode(AckMode mode) {
    assertRefused(
        app.withPropertyValues("spring.kafka.listener.ack-mode=" + mode),
        ValidListener.class,
        "acknowledgement mode " + mode);
    assertRefused(
        app.withPropertyValues("mode=" + mode), ListenerWithItsOwnAckMode.class, "mode " + mode);
  }

  /** ADR 0004. The listener's own mode wins over the one of the application. */
  @ParameterizedTest
  @EnumSource(names = {"RECORD", "BATCH"})
  void acceptsRecordAndBatchAcknowledgement(AckMode mode) {
    assertStarts(
        app.withPropertyValues("mode=" + mode, "spring.kafka.listener.ack-mode=MANUAL"),
        ListenerWithItsOwnAckMode.class);
  }

  /** G1. */
  @Test
  void refusesAutoCommit() {
    assertRefused(
        app.withPropertyValues("spring.kafka.consumer.enable-auto-commit=true"),
        ValidListener.class,
        "enable.auto.commit");
    assertRefused(
        app.withPropertyValues("spring.kafka.consumer.properties[enable.auto.commit]=true"),
        ValidListener.class,
        "enable.auto.commit");
  }

  /** G1. */
  @ParameterizedTest
  @ValueSource(strings = {"true", "TRUE"})
  void refusesAutoCommitSetOnTheListener(String value) {
    assertRefused(
        app.withPropertyValues("commit=" + value, "spring.kafka.consumer.enable-auto-commit=false"),
        ListenerWithItsOwnAutoCommit.class,
        "enable.auto.commit");
  }

  /** G1. Kafka trims the value, so this turns auto-commit on although Spring reads it as false. */
  @Test
  void refusesAutoCommitWithASpaceAfterIt() {
    assertRefused(app, ListenerWithASpaceAfterAutoCommit.class, "enable.auto.commit");
  }

  @Test
  void acceptsAListenerThatTurnsAutoCommitOff() {
    assertStarts(
        app.withPropertyValues("commit=false", "spring.kafka.consumer.enable-auto-commit=true"),
        ListenerWithItsOwnAutoCommit.class);
  }

  /** G1. With a transaction manager, Spring skips a failed event after some attempts. */
  @Test
  void refusesTransactions() {
    assertRefused(
        app.withPropertyValues("spring.kafka.producer.transaction-id-prefix=tx-"),
        ValidListener.class,
        "transactions");
  }

  /** G2. ORKA could not tell when it takes over a partition. */
  @Test
  void refusesATopicPattern() {
    assertRefused(app, PatternListener.class, "topicPattern");
  }

  /** G2. ORKA could not tell when it takes over a partition. */
  @Test
  void refusesPartitionsAssignedByHand() {
    assertRefused(app, PartitionListener.class, "topicPartitions");
  }

  /** ADR 0007. */
  @Test
  void refusesTwoListenersOnTheSameGroupAndTopic() {
    assertRefused(
        app.withBean(ValidListener.class).withPropertyValues("group=orders", "topic=payments"),
        ConfigurableListener.class,
        "consumer group orders and topic payments",
        ValidListener.class.getName() + ".handle");
    assertRefused(app, MethodWithTwoListeners.class, "group orders and topic payments");
  }

  /** ADR 0007. */
  @Test
  void acceptsTheSameTopicInAnotherGroupAndAnotherTopicInTheSameGroup() {
    var both = app.withBean(ValidListener.class);
    assertStarts(
        both.withPropertyValues("group=other", "topic=payments"), ConfigurableListener.class);
    assertStarts(
        both.withPropertyValues("group=orders", "topic=refunds"), ConfigurableListener.class);
  }

  /** ADR 0007. Two contexts are like two instances of the application. */
  @Test
  void acceptsTheSameListenerInTwoContexts() {
    app.withBean(ValidListener.class).run(first -> assertStarts(app, ValidListener.class));
  }

  /** ADR 0007. */
  @Test
  void refusesAListenerWithoutAConsumerGroup() {
    assertRefused(app, ListenerWithoutAGroup.class, "without a consumer group");
  }

  /** ADR 0007. */
  @Test
  void acceptsAGroupFromTheApplicationOrFromTheListenerId() {
    assertStarts(
        app.withPropertyValues("spring.kafka.consumer.group-id=orders"),
        ListenerWithoutAGroup.class);
    assertStarts(app, ListenerWithAnId.class);
  }

  /** ADR 0001. */
  @Test
  void refusesAnotherConsumerFactory() {
    assertRefused(
        app.withUserConfiguration(OwnConsumerFactory.class),
        ValidListener.class,
        "consumer factory " + OwnConsumerFactory.class.getName(),
        "DefaultKafkaConsumerFactory");
  }

  @Test
  void refusesAListenerWithItsOwnContainerPostProcessor() {
    assertRefused(app, ListenerWithItsOwnPostProcessor.class, "containerPostProcessor");
  }

  /** G1. Spring applies this enhancer after ORKA's, so it replaces ORKA's hook. */
  @Test
  void refusesAnEnhancerThatSetsAnotherContainerPostProcessor() {
    assertRefused(
        app.withUserConfiguration(OwnContainerFactory.class, OwnEnhancer.class),
        ValidListener.class,
        "containerPostProcessor");
  }

  /** G2. The event would count as handled before its result is known. */
  @ParameterizedTest
  @ValueSource(
      classes = {
        FutureListener.class,
        MonoListener.class,
        FluxListener.class,
        SuspendListener.class,
        AsyncListener.class,
        ComposedAsyncListener.class,
        ListenerInAnAsyncClass.class
      })
  void refusesAnAsyncListener(Class<?> listener) {
    assertRefused(app, listener, "async");
  }

  @ParameterizedTest
  @ValueSource(classes = {SendToListener.class, MessageListener.class})
  void refusesAReply(Class<?> listener) {
    assertRefused(app, listener, "@SendTo");
  }

  /** G1. */
  @ParameterizedTest
  @ValueSource(classes = {ConsumerListener.class, AcknowledgmentListener.class})
  void refusesAHandlerThatTakesTheConsumerOrTheAcknowledgment(Class<?> listener) {
    assertRefused(app, listener, "Consumer or Acknowledgment");
  }

  /** G1. */
  @Test
  void refusesABeanThatCanSeek() {
    assertRefused(app, SeekingListener.class, "ConsumerSeekAware");
  }

  /** G2. Retry topics let later events of a key overtake a failed one. */
  @Test
  void refusesRetryTopics() {
    assertRefused(app, RetryableTopicListener.class, "@RetryableTopic");
    assertRefused(
        app.withUserConfiguration(RetryTopics.class),
        ValidListener.class,
        "RetryTopicConfiguration");
  }

  /** G2. */
  @Test
  void refusesAShareGroup() {
    assertRefused(
        app.withUserConfiguration(ShareGroups.class), ShareGroupListener.class, "share group");
  }

  /** G1. */
  @ParameterizedTest
  @ValueSource(classes = {MethodWithoutKafkaListener.class, KafkaHandlerWithoutListener.class})
  void refusesAMethodThatIsNoListenerItself(Class<?> listener) {
    assertRefused(app, listener, "@KafkaListener");
  }

  /** G1. Each of these hides the annotation in another way. */
  @ParameterizedTest
  @ValueSource(classes = {ComposedAnnotation.class, InheritedAnnotation.class})
  void findsTheAnnotationWhereverSpringDoes(Class<?> listener) {
    assertRefused(app.withPropertyValues("mode=MANUAL"), listener, "acknowledgement mode MANUAL");
  }

  /** G1. */
  @Test
  void refusesAMethodBehindAProxy() {
    app.withBean(
            "proxy",
            Object.class,
            () -> {
              var proxy = new ProxyFactory(new MethodWithoutKafkaListener());
              proxy.setProxyTargetClass(true);
              return proxy.getProxy();
            })
        .run(context -> assertRefusal(context, MethodWithoutKafkaListener.class, "@KafkaListener"));
  }

  @Test
  void refusesALazyListenerWhenItIsCreated() {
    app.withBean(
            ConsumerListener.class,
            ConsumerListener::new,
            definition -> definition.setLazyInit(true))
        .withBean(
            PatternListener.class, PatternListener::new, definition -> definition.setLazyInit(true))
        .run(context -> {
          assertThat(context).hasNotFailed();
          for (var listener : List.of(ConsumerListener.class, PatternListener.class)) {
            assertThatThrownBy(() -> context.getBean(listener))
                .hasStackTraceContaining("@OrderedRetry on " + listener.getName() + ".handle");
          }
          assertThat(context.getBean(KafkaListenerEndpointRegistry.class))
              .extracting(KafkaListenerEndpointRegistry::getListenerContainers)
              .asInstanceOf(InstanceOfAssertFactories.COLLECTION)
              .isEmpty();
        });
  }

  @Test
  void leavesListenersWithoutTheAnnotationAlone() {
    app.withUserConfiguration(ShareGroups.class, OwnContainerFactory.class)
        .withBean(ValidListener.class)
        .withBean(PlainListeners.class)
        .withBean(PlainKafkaHandler.class)
        .run(context -> {
          assertThat(context).hasNotFailed();
          assertThat(context.getBean(KafkaListenerEndpointRegistry.class).getListenerContainerIds())
              .contains(
                  "batch",
                  "async",
                  "void-async",
                  "reply",
                  "ack",
                  "commit",
                  "transactions",
                  "pattern",
                  "partitions",
                  "share",
                  "retryable",
                  "consumer",
                  "same-1",
                  "same-2",
                  "no-group",
                  "post-processor",
                  "class");
        });
  }

  private static void assertRefused(
      ApplicationContextRunner app, Class<?> listener, String... words) {
    app.withBean(listener).run(context -> assertRefusal(context, listener, words));
  }

  private static void assertRefusal(
      AssertableApplicationContext context, Class<?> listener, String... words) {
    assertThat(context).hasFailed();
    assertThat(NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure()))
        .hasMessageStartingWith("@OrderedRetry on " + listener.getName() + ".handle ")
        .hasMessageContainingAll(words);
  }

  private static void assertStarts(ApplicationContextRunner app, Class<?> listener) {
    app.withBean(listener).run(context -> assertThat(context).hasNotFailed());
  }

  static class ValidListener {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders", concurrency = "3")
    void handle(String event) {}
  }

  static class ConfigurableListener {

    @OrderedRetry
    @KafkaListener(
        topics = {"unrelated", "${topic}"},
        groupId = "#{'${group}'}")
    void handle(String event) {}
  }

  static class MethodWithTwoListeners {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders")
    @KafkaListener(
        topics = {"refunds", "payments"},
        groupId = "orders")
    void handle(String event) {}
  }

  static class BatchListener {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders", batch = "true")
    void handle(List<String> events) {}
  }

  static class ListenerWithItsOwnAckMode {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders", ackMode = "${mode}")
    void handle(String event) {}
  }

  static class ListenerWithItsOwnAutoCommit {

    @OrderedRetry
    @KafkaListener(
        topics = "payments",
        groupId = "orders",
        properties = "enable.auto.commit=${commit}")
    void handle(String event) {}
  }

  static class ListenerWithASpaceAfterAutoCommit {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders", properties = "enable.auto.commit=true ")
    void handle(String event) {}
  }

  static class PatternListener {

    @OrderedRetry
    @KafkaListener(topicPattern = "pay.*", groupId = "orders")
    void handle(String event) {}
  }

  static class PartitionListener {

    @OrderedRetry
    @KafkaListener(
        groupId = "orders",
        topicPartitions =
            @TopicPartition(
                topic = "payments",
                partitionOffsets = @PartitionOffset(partition = "0", initialOffset = "0")))
    void handle(String event) {}
  }

  static class ListenerWithoutAGroup {

    @OrderedRetry
    @KafkaListener(topics = "payments")
    void handle(String event) {}
  }

  static class ListenerWithAnId {

    @OrderedRetry
    @KafkaListener(id = "orders", topics = "payments")
    void handle(String event) {}
  }

  static class ListenerWithItsOwnPostProcessor {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders", containerPostProcessor = "custom")
    void handle(String event) {}
  }

  static class OwnConsumerFactory {

    @Bean
    DefaultKafkaConsumerFactory<Object, Object> consumerFactory() {
      return new DefaultKafkaConsumerFactory<>(Map.of()) {};
    }
  }

  static class FutureListener {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders")
    CompletableFuture<Void> handle(String event) {
      return CompletableFuture.completedFuture(null);
    }
  }

  static class MonoListener {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders")
    Mono<Void> handle(String event) {
      return Mono.empty();
    }
  }

  static class FluxListener {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders")
    Flux<String> handle(String event) {
      return Flux.empty();
    }
  }

  /** What the Kotlin compiler makes of a {@code suspend} function. */
  static class SuspendListener {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders")
    Object handle(String event, Continuation<Object> continuation) {
      return event;
    }
  }

  static class AsyncListener {

    @Async
    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders")
    void handle(String event) {}
  }

  @Async
  @Retention(RetentionPolicy.RUNTIME)
  @interface InBackground {}

  static class ComposedAsyncListener {

    @InBackground
    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders")
    void handle(String event) {}
  }

  @InBackground
  static class AsyncClass {}

  static class ListenerInAnAsyncClass extends AsyncClass {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders")
    void handle(String event) {}
  }

  static class SendToListener {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders")
    @SendTo("replies")
    String handle(String event) {
      return event;
    }
  }

  static class MessageListener {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders")
    Message<String> handle(Message<String> event) {
      return event;
    }
  }

  static class ConsumerListener {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders")
    void handle(String event, Consumer<?, ?> consumer) {}
  }

  static class AcknowledgmentListener {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders")
    void handle(String event, Acknowledgment acknowledgment) {}
  }

  static class SeekingListener implements ConsumerSeekAware {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders")
    void handle(String event) {}
  }

  static class RetryableTopicListener {

    @OrderedRetry
    @RetryableTopic(autoCreateTopics = "false")
    @KafkaListener(topics = "payments", groupId = "orders")
    void handle(String event) {}
  }

  static class ShareGroupListener {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders", containerFactory = "shareGroups")
    void handle(String event) {}
  }

  static class MethodWithoutKafkaListener {

    @OrderedRetry
    void handle(String event) {}
  }

  @KafkaListener(topics = "payments", groupId = "orders")
  static class KafkaHandlerWithoutListener {

    @OrderedRetry
    @KafkaHandler
    void handle(String event) {}
  }

  @KafkaListener(topics = "payments", groupId = "orders", ackMode = "${mode}")
  @Target(ElementType.METHOD)
  @Retention(RetentionPolicy.RUNTIME)
  @interface PaymentsListener {}

  static class ComposedAnnotation {

    @OrderedRetry
    @PaymentsListener
    void handle(String event) {}
  }

  interface AnnotatedInterface {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders", ackMode = "${mode}")
    void handle(String event);
  }

  static class InheritedAnnotation implements AnnotatedInterface {

    @Override
    public void handle(String event) {}
  }

  static class PlainListeners implements ConsumerSeekAware {

    @KafkaListener(id = "batch", topics = "payments", batch = "true")
    void batch(List<String> events) {}

    @KafkaListener(id = "async", topics = "payments")
    CompletableFuture<Void> async(String event) {
      return CompletableFuture.completedFuture(null);
    }

    @Async
    @KafkaListener(id = "void-async", topics = "payments")
    void voidAsync(String event) {}

    @KafkaListener(id = "reply", topics = "payments")
    @SendTo("replies")
    String reply(String event) {
      return event;
    }

    @KafkaListener(id = "ack", topics = "payments", ackMode = "MANUAL")
    void acknowledge(String event, Acknowledgment acknowledgment) {}

    @KafkaListener(id = "commit", topics = "payments", properties = "enable.auto.commit=true")
    void autoCommit(String event) {}

    @KafkaListener(id = "transactions", topics = "payments", containerFactory = "own")
    void transactions(String event) {}

    @KafkaListener(id = "pattern", topicPattern = "pay.*")
    void pattern(String event) {}

    @KafkaListener(
        id = "partitions",
        topicPartitions = @TopicPartition(topic = "payments", partitions = "0"))
    void partitions(String event) {}

    @KafkaListener(id = "share", topics = "payments", containerFactory = "shareGroups")
    void share(String event) {}

    @KafkaListener(id = "retryable", topics = "payments")
    @RetryableTopic(autoCreateTopics = "false")
    void retryable(String event) {}

    @KafkaListener(id = "consumer", topics = "payments")
    void consumer(String event, Consumer<?, ?> consumer) {}

    @KafkaListener(id = "same-1", topics = "payments", groupId = "orders")
    @KafkaListener(id = "same-2", topics = "payments", groupId = "orders")
    void sameGroupAndTopic(String event) {}

    @KafkaListener(id = "no-group", topics = "payments", idIsGroup = false)
    void noGroup(String event) {}

    @KafkaListener(id = "post-processor", topics = "payments", containerPostProcessor = "doNothing")
    void postProcessor(String event) {}
  }

  @KafkaListener(id = "class", topics = "payments")
  static class PlainKafkaHandler {

    @KafkaHandler
    void handle(String event) {}
  }

  static class ShareGroups {

    @Bean
    ShareKafkaListenerContainerFactory<Object, Object> shareGroups() {
      var factory =
          new ShareKafkaListenerContainerFactory<Object, Object>(
              new DefaultShareConsumerFactory<>(Map.of()));
      factory.setAutoStartup(false);
      return factory;
    }
  }

  static class OwnEnhancer {

    @Bean
    static AnnotationEnhancer enhancer() {
      return (attributes, element) -> {
        attributes.put("containerPostProcessor", "doNothing");
        return attributes;
      };
    }
  }

  static class RetryTopics {

    @Bean
    RetryTopicConfiguration retryTopics(KafkaTemplate<Object, Object> template) {
      return RetryTopicConfigurationBuilder.newInstance()
          .includeTopic("payments")
          .doNotAutoCreateRetryTopics()
          .create(template);
    }
  }

  /** Has transactions, and a consumer factory that ORKA can't copy. */
  static class OwnContainerFactory {

    @Bean
    ConcurrentKafkaListenerContainerFactory<Object, Object> own() {
      var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
      factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(Map.of()) {});
      factory.setAutoStartup(false);
      factory
          .getContainerProperties()
          .setKafkaAwareTransactionManager(new KafkaTransactionManager<>(transactionalProducers()));
      return factory;
    }

    private static DefaultKafkaProducerFactory<Object, Object> transactionalProducers() {
      var producers = new DefaultKafkaProducerFactory<Object, Object>(Map.of());
      producers.setTransactionIdPrefix("tx-");
      return producers;
    }

    @Bean
    ContainerPostProcessor<Object, Object, AbstractMessageListenerContainer<Object, Object>>
        doNothing() {
      return container -> {};
    }
  }
}
