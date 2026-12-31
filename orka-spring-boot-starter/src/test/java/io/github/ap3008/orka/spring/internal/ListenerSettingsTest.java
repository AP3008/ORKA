package io.github.ap3008.orka.spring.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import io.github.ap3008.orka.core.internal.FallbackException;
import io.github.ap3008.orka.spring.OrderedRetry;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ApplicationContext;
import org.springframework.core.annotation.AliasFor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.AcknowledgingConsumerAwareMessageListener;

/** The settings on {@link OrderedRetry}, in small apps without a Kafka. */
class ListenerSettingsTest {

  /** Has no database, so a refusal also shows that ORKA didn't look for one yet. */
  private final ApplicationContextRunner app =
      new ApplicationContextRunner()
          .withConfiguration(
              AutoConfigurations.of(KafkaAutoConfiguration.class, OrkaAutoConfiguration.class))
          .withPropertyValues("spring.kafka.listener.auto-startup=false");

  @Test
  void defaultsAreTheDocumentedOnes() {
    var defaults =
        Stream.of(OrderedRetry.class.getDeclaredMethods())
            .collect(
                Collectors.toMap(
                    setting -> setting.getName(), setting -> setting.getDefaultValue()));

    assertThat(defaults)
        .isEqualTo(
            Map.of(
                "maxAttempts", "100",
                "initialDelay", "1s",
                "maxDelay", "60s",
                "maxHeldPerPartition", "10000",
                "workers", "4"));
  }

  /**
   * Each listener fails until its partition is full. One has only defaults, one has a setting from
   * the app's configuration, and one gets its settings through an annotation of the app.
   */
  @Test
  @ExtendWith(OutputCaptureExtension.class)
  void everyListenerKeepsItsOwnSettings(CapturedOutput output) {
    assertThatThrownBy(() -> Class.forName("io.micrometer.core.instrument.MeterRegistry"))
        .isInstanceOf(ClassNotFoundException.class);
    var database = TestDatabase.create();
    app.withConfiguration(AutoConfigurations.of(DataSourceAutoConfiguration.class))
        .withPropertyValues(database.settings())
        .withPropertyValues("payments.attempts=1", "payments.workers=2")
        .withBean(Listeners.class)
        .run(context -> {
          assertThat(context).hasNotFailed();

          fail(context, "defaults", 0);
          fail(context, "configured", 0);
          assertThatThrownBy(() -> fail(context, "configured", 1))
              .isInstanceOf(FallbackException.class);
          fail(context, "composed", 0);
          fail(context, "composed", 1);
          assertThatThrownBy(() -> fail(context, "composed", 2))
              .isInstanceOf(FallbackException.class);

          assertThat(
                  database.query(
                      "select distinct group_id || ' ' || state from orka.held_key order by 1"))
              .containsExactly(
                  "composed WAITING", "configured NEEDS_ATTENTION", "defaults WAITING");
          assertThat(firstWait(database, "defaults")).isBetween(0.8, 1.2);
          assertThat(firstWait(database, "composed")).isBetween(2880.0, 4320.0);
          assertThat(workers("defaults")).isEqualTo(4);
          assertThat(output).contains("80%", "needs attention").doesNotContain("customer 0");
          assertThat(workers("configured")).isEqualTo(2);
          assertThat(workers("composed")).isEqualTo(1);
        });
  }

  @ParameterizedTest
  @CsvSource({
    "maxAttempts, 0, 1 or more",
    "maxAttempts, -1, 1 or more",
    "maxAttempts, many, a whole number",
    "maxAttempts, 1.5, a whole number",
    "maxAttempts, 2147483648, a whole number from 1 to 2147483647",
    "maxAttempts, #{1 + 1}, a whole number",
    "maxAttempts, '', a whole number",
    "initialDelay, 0s, above 0",
    "initialDelay, -1s, above 0",
    "initialDelay, soon, a duration",
    "initialDelay, 2m, at least initialDelay",
    "maxDelay, 0s, at least initialDelay",
    "maxDelay, -1s, at least initialDelay",
    "maxDelay, 999ms, at least initialDelay",
    "maxDelay, later, a duration",
    "maxDelay, 366d, at most 365 days",
    "maxDelay, 9223372036854775807d, a duration",
    "maxHeldPerPartition, 0, 1 or more",
    "maxHeldPerPartition, -1, 1 or more",
    "maxHeldPerPartition, '10,000', a whole number",
    "workers, 0, 1 or more",
    "workers, -1, 1 or more",
    "workers, few, a whole number"
  })
  void refusesAValueThatIsNotAllowed(String setting, String value, String rule) {
    app.withPropertyValues("setting." + setting + "=" + value)
        .withBean(ConfigurableListener.class)
        .run(context -> {
          assertThat(context).hasFailed();
          assertThat(context.getStartupFailure())
              .isExactlyInstanceOf(IllegalStateException.class)
              .hasMessageContainingAll(
                  "@OrderedRetry on " + ConfigurableListener.class.getName() + ".handle ",
                  rule,
                  "%s = \"${setting.%s:".formatted(setting, setting),
                  "(\"" + value + "\")");
        });
  }

  @Test
  void refusesAPlaceholderThatNothingSets() {
    app.withBean(UnsetListener.class)
        .run(context ->
            assertThat(context)
                .getFailure()
                .hasMessageContainingAll(
                    UnsetListener.class.getName() + ".handle", "maxAttempts", "payments.attempts"));
  }

  @SuppressWarnings("unchecked")
  private static void fail(ApplicationContext app, String listener, long position) {
    var container = app.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer(listener);
    var record = new ConsumerRecord<>("payments", 0, position, "customer " + position, "deposit");
    for (boolean isKey : new boolean[] {true, false}) {
      new RawBytesDeserializer<>(new StringDeserializer(), isKey)
          .deserialize(
              "payments",
              record.headers(),
              ByteBuffer.wrap((isKey ? record.key() : record.value()).getBytes(UTF_8)));
    }
    ((AcknowledgingConsumerAwareMessageListener<String, String>)
            container.getContainerProperties().getMessageListener())
        .onMessage(record, null, mock(Consumer.class));
  }

  /** In seconds. */
  private static double firstWait(TestDatabase database, String group) {
    return Double.parseDouble(
        database
            .query(
                "select extract(epoch from min(next_attempt_at - held_at)) from orka.held_key"
                    + " join orka.held_event using (group_id, key_hash) where group_id = '%s'"
                        .formatted(group))
            .getFirst());
  }

  private static long workers(String listener) {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(thread -> thread.getName().startsWith("orka-" + listener + "-worker-"))
        .count();
  }

  static class Listeners {

    @OrderedRetry
    @KafkaListener(id = "defaults", topics = "payments")
    void defaults(String event) {
      throw new IllegalStateException("boom");
    }

    @OrderedRetry(
        maxAttempts = "${payments.attempts}",
        maxHeldPerPartition = "1",
        workers = "${payments.workers}")
    @KafkaListener(id = "configured", topics = "payments")
    void configured(String event) {
      throw new IllegalStateException("boom");
    }

    @PatientRetry(firstWait = "1h")
    @KafkaListener(id = "composed", topics = "payments")
    void composed(String event) {
      throw new IllegalStateException("boom");
    }
  }

  @OrderedRetry(maxDelay = "2h", maxHeldPerPartition = "2", workers = "1")
  @Retention(RetentionPolicy.RUNTIME)
  @interface PatientRetry {

    @AliasFor(annotation = OrderedRetry.class, attribute = "initialDelay")
    String firstWait();
  }

  static class ConfigurableListener {

    @OrderedRetry(
        maxAttempts = "${setting.maxAttempts:100}",
        initialDelay = "${setting.initialDelay:1s}",
        maxDelay = "${setting.maxDelay:60s}",
        maxHeldPerPartition = "${setting.maxHeldPerPartition:10000}",
        workers = "${setting.workers:4}")
    @KafkaListener(topics = "payments", groupId = "orders")
    void handle(String event) {}
  }

  static class UnsetListener {

    @OrderedRetry(maxAttempts = "${payments.attempts}")
    @KafkaListener(topics = "payments", groupId = "orders")
    void handle(String event) {}
  }
}
