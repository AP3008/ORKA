package io.github.ap3008.orka.spring.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Named.named;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.notNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.ap3008.orka.core.internal.HoldStore;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.FieldSource;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.convert.ConverterNotFoundException;
import org.springframework.core.convert.TypeDescriptor;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.KafkaListenerConfigurer;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistrar;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.listener.AcknowledgingConsumerAwareMessageListener;
import org.springframework.kafka.listener.KafkaListenerErrorHandler;
import org.springframework.kafka.support.converter.ConversionException;
import org.springframework.kafka.support.converter.StringJacksonJsonMessageConverter;
import org.springframework.messaging.MessageHandlingException;
import org.springframework.messaging.converter.MessageConversionException;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.messaging.support.GenericMessage;
import org.springframework.validation.Validator;
import org.springframework.validation.annotation.Validated;

/**
 * ADR 0006 with Spring's own listeners, but without a Kafka. ORKA looks for the names of some of
 * Spring's methods, so these tests fail if a new version of Spring changes them.
 */
class ConversionFailureTest {

  private static final AnnotationConfigApplicationContext APP =
      new AnnotationConfigApplicationContext(App.class);

  private final HoldStore store = mock();
  private final Consumer<?, ?> consumer = mock();

  @AfterAll
  static void closeApp() {
    APP.close();
  }

  @BeforeEach
  void nothingIsHeld() {
    when(store.takeOver(any(), anyLong(), anyLong()))
        .thenReturn(new HoldStore.Takeover(List.of(), Set.of(), 0, null, null));
  }

  /**
   * G2. The first one fails in {@code toMessagingMessage}, the others while Spring gets arguments.
   */
  @ParameterizedTest
  @CsvSource({
    "converter, {broken",
    "payload, text",
    "payload,",
    "validated, text",
    "missingHeader, text",
    "wrongHeader, text",
    "errorHandlerThatRethrows, text"
  })
  void needsAttentionIfSpringCannotCallTheHandler(String listener, @Nullable String value) {
    deliver(listener, value);

    verify(store).hold(any(), anyLong(), any(), any(), anyString(), isNull());
  }

  static final List<Named<Handler>> HANDLER_FAILURES =
      List.of(
          throwing("MessageConversionException", new MessageConversionException("boom")),
          throwing(
              "one inside another",
              new MessageConversionException("boom", new MessageConversionException("boom"))),
          throwing("ConversionException of Spring Kafka", new ConversionException("boom", null)),
          throwing(
              "ConversionException of Spring",
              new ConverterNotFoundException(null, TypeDescriptor.valueOf(String.class))),
          throwing(
              "MessageHandlingException",
              new MessageHandlingException(new GenericMessage<>("text"), "boom")),
          throwing("no stack trace", withoutStackTrace()),
          named(
              "created in the handler",
              () -> {
                throw new MessageConversionException("boom");
              }),
          named(
              "Spring's converter, called by the handler",
              () -> springListener("converter").onMessage(event("{broken"), null, null)),
          named(
              "another handler, called by the handler",
              () -> springListener("payload").onMessage(event("text"), null, null)),
          named(
              "Spring's converter on another thread",
              () -> failOnAnotherThread("converter", "{broken")),
          named("another handler on another thread", () -> failOnAnotherThread("payload", "text")));

  /** The exceptions exist before the event arrives, like one that a handler keeps in a constant. */
  private static Named<Handler> throwing(String name, RuntimeException failure) {
    return named(
        name,
        () -> {
          throw failure;
        });
  }

  /** G2: the handler ran, so a retry may help, whatever it threw. */
  @ParameterizedTest
  @FieldSource("HANDLER_FAILURES")
  void retriesWhateverTheHandlerThrows(Handler handler) {
    APP.getBean(App.class).handler = handler;

    deliver("handler", "text");

    verify(store).hold(any(), anyLong(), any(), any(), anyString(), notNull());
  }

  /** G2. The error handler is the app's own code, and may work the next time. */
  @Test
  void retriesWhatAnErrorHandlerThrowsAboutAConversionFailure() {
    deliver("errorHandlerThatFails", "text");

    verify(store).hold(any(), anyLong(), any(), any(), anyString(), notNull());
  }

  private static MessageConversionException withoutStackTrace() {
    var failure = new MessageConversionException("boom");
    failure.setStackTrace(new StackTraceElement[0]);
    return failure;
  }

  /** Throws the conversion failure itself, as a handler that waits for its own threads can. */
  private static void failOnAnotherThread(String listener, String value) {
    try {
      CompletableFuture.runAsync(() -> springListener(listener).onMessage(event(value), null, null))
          .join();
    } catch (CompletionException e) {
      var failure = (RuntimeException) e.getCause();
      throw failure.getCause() instanceof MessageConversionException cause ? cause : failure;
    }
  }

  private void deliver(String listener, @Nullable String value) {
    var container = container(listener);
    var spring = container.getContainerProperties().getMessageListener();
    try {
      OrderedRetryListener.wrap(container, listener, store, OrderedRetryListenerTest.RETRIES)
          .onMessage(event(value), null, consumer);
    } finally {
      container.getContainerProperties().setMessageListener(spring);
    }
  }

  @SuppressWarnings("unchecked")
  private static AbstractMessageListenerContainer<Object, Object> container(String listener) {
    return (AbstractMessageListenerContainer<Object, Object>)
        APP.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer(listener);
  }

  @SuppressWarnings("unchecked")
  private static AcknowledgingConsumerAwareMessageListener<Object, Object> springListener(
      String listener) {
    return (AcknowledgingConsumerAwareMessageListener<Object, Object>)
        container(listener).getContainerProperties().getMessageListener();
  }

  /** An event of Sam, as Kafka gives it to the listener. Its header is never a number. */
  private static ConsumerRecord<Object, Object> event(@Nullable String value) {
    var headers = new RecordHeaders().add("text", "abc".getBytes(UTF_8));
    var key = read("sam", true, headers);
    var read = value == null ? null : read(value, false, headers);
    return new ConsumerRecord<>(
        "payments", 0, 0, 0, TimestampType.CREATE_TIME, 3, 0, key, read, headers, Optional.empty());
  }

  private static @Nullable String read(String text, boolean isKey, Headers headers) {
    return new RawBytesDeserializer<>(new StringDeserializer(), isKey)
        .deserialize("payments", headers, ByteBuffer.wrap(text.getBytes(UTF_8)));
  }

  record Payment(int amount) {}

  @FunctionalInterface
  interface Handler {
    void handle() throws Exception;
  }

  @Configuration(proxyBeanMethods = false)
  @EnableKafka
  static class App implements KafkaListenerConfigurer {

    volatile Handler handler = () -> {};

    @Override
    public void configureKafkaListeners(KafkaListenerEndpointRegistrar registrar) {
      registrar.setValidator(
          Validator.forInstanceOf(
              String.class, (text, errors) -> errors.reject("invalid", "never valid")));
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<Object, Object> kafkaListenerContainerFactory() {
      var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
      factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(Map.of()));
      factory.setAutoStartup(false);
      return factory;
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<Object, Object> json() {
      var factory = kafkaListenerContainerFactory();
      factory.setRecordMessageConverter(new StringJacksonJsonMessageConverter());
      return factory;
    }

    @Bean
    KafkaListenerErrorHandler rethrows() {
      return (message, failure) -> {
        throw failure;
      };
    }

    @Bean
    KafkaListenerErrorHandler fails() {
      return (message, failure) -> {
        throw new IllegalStateException("boom", failure);
      };
    }

    @KafkaListener(id = "converter", topics = "payments", containerFactory = "json")
    void converter(Payment payment) {
      throw new AssertionError("The handler must not run");
    }

    @KafkaListener(id = "payload", topics = "payments")
    void payload(@Payload Payment payment) {
      throw new AssertionError("The handler must not run");
    }

    @KafkaListener(id = "validated", topics = "payments")
    void validated(@Payload @Validated String text) {
      throw new AssertionError("The handler must not run");
    }

    @KafkaListener(id = "missingHeader", topics = "payments")
    void missingHeader(@Payload String text, @Header("missing") String header) {
      throw new AssertionError("The handler must not run");
    }

    @KafkaListener(id = "wrongHeader", topics = "payments")
    void wrongHeader(@Payload String text, @Header("text") int header) {
      throw new AssertionError("The handler must not run");
    }

    @KafkaListener(id = "errorHandlerThatRethrows", topics = "payments", errorHandler = "rethrows")
    void errorHandlerThatRethrows(@Payload Payment payment) {
      throw new AssertionError("The handler must not run");
    }

    @KafkaListener(id = "errorHandlerThatFails", topics = "payments", errorHandler = "fails")
    void errorHandlerThatFails(@Payload Payment payment) {
      throw new AssertionError("The handler must not run");
    }

    @KafkaListener(id = "handler", topics = "payments")
    void handler(@Payload String text) throws Exception {
      handler.handle();
    }
  }
}
