package io.github.ap3008.orka.spring.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.spring.OrderedRetry;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration;
import org.springframework.boot.json.JsonParserFactory;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.io.ClassPathResource;
import org.springframework.kafka.annotation.KafkaListener;

/** The {@code orka.*} settings, in small apps without a Kafka. */
class AppSettingsTest {

  private final ApplicationContextRunner app =
      new ApplicationContextRunner()
          .withConfiguration(
              AutoConfigurations.of(
                  DataSourceAutoConfiguration.class,
                  KafkaAutoConfiguration.class,
                  OrkaAutoConfiguration.class))
          .withPropertyValues("spring.kafka.listener.auto-startup=false");

  @ParameterizedTest
  @CsvSource({"unrelated=1, true, P7D", "orka.skipped-retention=, true, P7D"})
  void defaultsAreTheDocumentedOnes(String setting, boolean migrate, Duration retention) {
    app.withPropertyValues(setting, "spring.datasource.url=jdbc:postgresql://localhost:1/none")
        .run(context ->
            assertThat(context.getBean(OrkaProperties.class))
                .isEqualTo(new OrkaProperties(migrate, retention)));
  }

  @ParameterizedTest
  @CsvSource({
    "skipped-retention, 0s, 'above 0 and at most 36500 days, but is PT0S'",
    "skipped-retention, -1d, 'above 0 and at most 36500 days, but is PT-24H'",
    "skipped-retention, 36501d, 'above 0 and at most 36500 days, but is PT876024H'",
    "skipped-retention, long, [long]",
    "migrate, perhaps, [perhaps]"
  })
  void refusesAValueThatIsNotAllowed(String setting, String value, String reason) {
    app.withPropertyValues("orka." + setting + "=" + value)
        .run(context ->
            assertThat(context)
                .getFailure()
                .hasStackTraceContaining("orka." + setting)
                .hasStackTraceContaining(reason));
  }

  @Test
  void editorsCanCompleteThem() throws Exception {
    var metadata =
        new ClassPathResource("META-INF/spring-configuration-metadata.json")
            .getContentAsString(UTF_8);

    assertThat(metadata).doesNotContain("{@");
    assertThat((List<?>) JsonParserFactory.getJsonParser().parseMap(metadata).get("properties"))
        .extracting(
            setting -> ((Map<?, ?>) setting).get("name"),
            setting -> ((Map<?, ?>) setting).get("defaultValue"),
            setting -> ((Map<?, ?>) setting).get("description") != null)
        .containsExactlyInAnyOrder(
            tuple("orka.migrate", true, true), tuple("orka.skipped-retention", "7d", true));
  }

  /** The app has two listeners, but one clean-up, which runs right after the start. */
  @Test
  void cleansUpOnceForAllListenersWithTheRetentionOfTheApp() {
    var database = TestDatabase.create();
    var withListeners = app.withPropertyValues(database.settings()).withBean(TwoListeners.class);
    withListeners.run(context -> {
      var store = context.getBean(OrkaDatabase.class).store();
      var partition = new GroupPartition("orders", "payments", 0);
      long epoch = store.raiseEpoch(partition);
      store.takeOver(partition, epoch, 0);
      for (int days : new int[] {4, 6, 8}) {
        var key = new byte[] {(byte) days};
        store.hold(
            partition,
            epoch,
            key,
            new RawEvent(days, 0, "CreateTime", null, key, key, List.of()),
            "boom",
            null);
        store.skip(partition, key, days, "Ada", "bad data");
      }
      await().until(() -> cleanUps() == 1);
    });
    await().until(() -> cleanUps() == 0);
    database.execute(
        "update orka.held_event set finished_at = now() - record_offset * interval '1 day'");
    var kept =
        "select record_offset::text from orka.held_event where key_hash is not null order by 1";

    withListeners.run(context ->
        await().untilAsserted(() -> assertThat(database.query(kept)).containsExactly("4", "6")));
    withListeners
        .withPropertyValues("orka.skipped-retention=5d")
        .run(context ->
            await().untilAsserted(() -> assertThat(database.query(kept)).containsExactly("4")));
    assertThat(database.query("select skipped_by from orka.held_event")).hasSize(3);
  }

  @Test
  void anAppWithoutAnOrkaListenerHasNoCleanUp() {
    app.withPropertyValues("spring.datasource.url=jdbc:postgresql://localhost:1/none")
        .run(context -> {
          assertThat(context).hasNotFailed();
          await().until(() -> cleanUps() == 0);
        });
  }

  /** Spring can stop and start an app, and a lazy bean can bring the first listener late. */
  @Test
  void theCleanUpFollowsTheAppAndItsFirstListener() {
    app.withPropertyValues(TestDatabase.create().settings())
        .withBean(TwoListeners.class, TwoListeners::new, bean -> bean.setLazyInit(true))
        .run(context -> {
          await().until(() -> cleanUps() == 0);
          context.getBean(TwoListeners.class);
          await().until(() -> cleanUps() == 1);
          context.stop();
          await().until(() -> cleanUps() == 0);
          context.start();
          await().until(() -> cleanUps() == 1);
        });
  }

  private static long cleanUps() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(thread -> thread.getName().startsWith("orka-clean-up-"))
        .count();
  }

  static class TwoListeners {

    @OrderedRetry
    @KafkaListener(topics = "payments", groupId = "orders")
    void payments(String event) {}

    @OrderedRetry
    @KafkaListener(topics = "refunds", groupId = "orders")
    void refunds(String event) {}
  }
}
