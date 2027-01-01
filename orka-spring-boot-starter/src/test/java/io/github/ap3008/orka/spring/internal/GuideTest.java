package io.github.ap3008.orka.spring.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.spring.OrderedRetry;
import io.github.ap3008.orka.store.postgres.internal.PostgresHoldStore;
import io.github.ap3008.orka.store.postgres.internal.PostgresSchema;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.json.JsonParserFactory;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;

/**
 * Compares {@code docs/guide.md} with the code, and runs its examples without a Kafka. Gradle runs
 * this again when only the guide changes.
 */
@Timeout(60)
class GuideTest {

  private static final Path EXAMPLES =
      Path.of("src/test/java/io/github/ap3008/orka/spring/internal/GuideExamples.java");

  private final String guide;

  GuideTest() throws IOException {
    guide = Files.readString(Path.of("../docs/guide.md"));
  }

  @Test
  void theSettingsTableHasTheRealDefaults() throws Exception {
    var real = new TreeMap<String, String>();
    for (var setting : OrderedRetry.class.getDeclaredMethods()) {
      real.put(setting.getName(), (String) setting.getDefaultValue());
    }
    var metadata =
        new ClassPathResource("META-INF/spring-configuration-metadata.json")
            .getContentAsString(UTF_8);
    for (var each :
        (List<?>) JsonParserFactory.getJsonParser().parseMap(metadata).get("properties")) {
      var setting = (Map<?, ?>) each;
      real.put((String) setting.get("name"), String.valueOf(setting.get("defaultValue")));
    }

    var rows = Pattern.compile("^\\| `([\\w.-]+)` \\| `([^`]+)` \\|", Pattern.MULTILINE);
    assertThat(rows.matcher(guide).results().map(row -> row.group(1) + " = " + row.group(2)))
        .containsExactlyInAnyOrderElementsOf(
            real.entrySet().stream()
                .map(setting -> setting.getKey() + " = " + setting.getValue())
                .toList());
  }

  @Test
  void everyJavaBlockIsCompiled() throws Exception {
    var examples = withoutIndentation(Files.readString(EXAMPLES));
    assertThat(blocks("java"))
        .isNotEmpty()
        .allSatisfy(block -> assertThat(examples).contains(withoutIndentation(block)));
  }

  /** The names come from the registry of an app that runs the guide's listeners and YAML. */
  @Test
  void theGuideNamesEveryMetric() {
    app(TestDatabase.create())
        .withBean(SimpleMeterRegistry.class)
        .withBean(ShippingListener.class)
        .withBean(RefundListener.class)
        .run(context -> {
          assertThat(context).hasNotFailed();
          var metrics =
              context.getBean(SimpleMeterRegistry.class).getMeters().stream()
                  .map(meter -> meter.getId())
                  .filter(id -> id.getName().startsWith("orka."))
                  .toList();
          var rows = new HashMap<String, String>();
          Pattern.compile("^\\| `(orka\\.[\\w.]+)` \\| (Gauge|Counter|Timer) .*", Pattern.MULTILINE)
              .matcher(guide)
              .results()
              .forEach(row -> rows.put(row.group(1), row.group()));
          assertThat(metrics).extracting(id -> id.getName()).hasSameElementsAs(rows.keySet());
          for (var id : metrics) {
            assertThat(id.getTags()).extracting(Tag::getKey).contains("group", "topic");
            for (var tag : id.getTags()) {
              if (!List.of("group", "topic").contains(tag.getKey())) {
                assertThat(rows.get(id.getName()))
                    .contains("`" + tag.getKey() + "`", "`" + tag.getValue() + "`");
              }
            }
          }
        });
  }

  @Test
  void theMarkedDataSourceIsTheOneThatOrkaUses() {
    var main = TestDatabase.create();
    var marked = TestDatabase.create();
    app(main)
        .withUserConfiguration(OrkaDatabaseConfiguration.class)
        .withPropertyValues(
            "orka-database.jdbc-url=" + marked.url(),
            "orka-database.username=" + marked.connect().getUsername(),
            "orka-database.password=" + marked.connect().getPassword())
        .withBean(ShippingListener.class)
        .run(context -> assertThat(context).hasNotFailed());

    assertThat(marked.tables()).contains("orka.held_event");
    assertThat(main.tables()).isEmpty();
  }

  /** G5. An event can run twice at the same moment, for example on a server that was frozen. */
  @Test
  void theEventIdExampleCountsEachPaymentOnce() {
    var database = TestDatabase.create();
    database.execute(sqlWith("create table handled_payment"));
    database.execute("insert into balance values ('sam', 0)");

    app(database)
        .withBean(BalanceListener.class)
        .run(context -> {
          var listener = context.getBean(BalanceListener.class);
          var together = new CyclicBarrier(2);
          Callable<Boolean> handleAll =
              () -> {
                for (int i = 0; i < 50; i++) {
                  together.await();
                  listener.handle(new Payment("payment " + i, "sam", 1));
                }
                return true;
              };
          try (var threads = Executors.newFixedThreadPool(2)) {
            for (var run : threads.invokeAll(List.of(handleAll, handleAll))) {
              assertThat(run.get()).isTrue();
            }
          }
        });

    assertThat(database.query("select cents::text from balance")).containsExactly("50");
  }

  /** G1. If the ID stayed behind without its effect, the retry would do nothing. */
  @Test
  void theEventIdExampleStartsCleanAfterAFailure() {
    var database = TestDatabase.create();
    database.execute(sqlWith("create table handled_payment"));
    database.execute("insert into balance values ('sam', 0)");

    app(database)
        .withBean(BalanceListener.class)
        .run(context -> {
          var listener = context.getBean(BalanceListener.class);
          database.execute("alter table balance rename to missing");
          assertThatThrownBy(() -> listener.handle(new Payment("payment", "sam", 1)))
              .isInstanceOf(DataAccessException.class);
          database.execute("alter table missing rename to balance");
          listener.handle(new Payment("payment", "sam", 1));
        });

    assertThat(database.query("select cents::text from balance")).containsExactly("1");
  }

  /** Runs the SQL as a team with {@code orka.migrate=false} does, and the app with its rights. */
  @Test
  void theSqlWorksAndGivesTheAppEnoughRights() throws Exception {
    var database = TestDatabase.create();
    database.execute("create role payments_app login password 'app'");
    database.execute(sqlWith("create schema orka"));
    database.execute(
        new ClassPathResource(
                "io/github/ap3008/orka/store/postgres/migration/V1__create_tables.sql")
            .getContentAsString(UTF_8));
    database.execute(sqlWith("grant"));
    var heldKeys = sqlWith("from orka.held_key").replace(";", "");

    app(database)
        .withPropertyValues(
            "orka.migrate=false",
            "spring.datasource.username=payments_app",
            "spring.datasource.password=app")
        .withBean(ShippingListener.class)
        .withBean(Holds.class)
        .run(context -> {
          assertThat(context).hasNotFailed();
          var holds = context.getBean(Holds.class);
          assertThat(holds.nothingIsHeld()).isTrue();
          assertThat(database.query("select h::text from (" + heldKeys + ") h")).isEmpty();

          hold(
              context.getBean(OrkaDatabase.class).store(),
              new GroupPartition("balances", "payments", 0),
              "sam",
              "priya");
          assertThat(holds.nothingIsHeld()).isFalse();
          assertThat(database.query("select h::text from (" + heldKeys + ") h"))
              .containsExactly("(balances,payments,2)");

          var oldest = holds.needingAttention(null).getFirst();
          holds.skipOldest(oldest.id(), oldest.oldestPosition(), "Ada", "bad data");
          assertThat(holds.retryAll()).isOne();
        });
  }

  /**
   * G1. An owner leaves out every position that is stored, so a new topic's event at the position
   * of a skipped one would never run. Held events and other groups and topics stay, even if the SQL
   * is run too early.
   */
  @Test
  void theSqlForARecreatedTopicForgetsTheOldPositions() {
    var database = TestDatabase.create();
    PostgresSchema.migrate(database.connect());
    var store = new PostgresHoldStore(database.connect());
    var partition = new GroupPartition("balances", "payments", 0);
    hold(store, partition, "sam", "priya");
    for (var other :
        List.of(
            new GroupPartition("another group", "payments", 0),
            new GroupPartition("balances", "another topic", 0))) {
      hold(store, other, "lee");
      var key = store.list(other.group(), other.topic(), false, null, 1).getFirst();
      store.skip(other, key.keyHash(), key.oldestPosition(), "Ada", "bad data");
    }
    var keys = store.list("balances", "payments", false, null, 2);
    var skipped = keys.get(0);
    store.skip(partition, skipped.keyHash(), skipped.oldestPosition(), "Ada", "bad data");
    assertThat(takeOver(store, partition).storedPositions()).contains(skipped.oldestPosition());

    database.execute(sqlWith("delete from orka.held_event"));

    assertThat(
            database.query(
                "select group_id || ', ' || topic || ', ' || state from orka.held_event"))
        .containsExactlyInAnyOrder(
            "balances, payments, HELD",
            "another group, payments, SKIPPED",
            "balances, another topic, SKIPPED");
    assertThat(database.query("select group_id || ', ' || topic from orka.partition_claim"))
        .containsExactlyInAnyOrder("another group, payments", "balances, another topic");
    assertThat(takeOver(store, partition).storedPositions())
        .containsExactly(keys.get(1).oldestPosition());
  }

  private static HoldStore.Takeover takeOver(PostgresHoldStore store, GroupPartition partition) {
    return store.takeOver(partition, store.raiseEpoch(partition), 0);
  }

  /** Each key needs attention at once. */
  private static void hold(PostgresHoldStore store, GroupPartition partition, String... keys) {
    long epoch = store.raiseEpoch(partition);
    store.takeOver(partition, epoch, 0);
    for (int i = 0; i < keys.length; i++) {
      var key = keys[i].getBytes(UTF_8);
      var event = new RawEvent(i, 0, "CreateTime", null, key, null, List.of());
      store.hold(partition, epoch, Arrays.copyOf(key, 32), event, "boom", null);
    }
  }

  /** An app with all of the guide's YAML, except where its database is. */
  private ApplicationContextRunner app(TestDatabase database) {
    var yaml = new YamlPropertiesFactoryBean();
    yaml.setResources(
        blocks("yaml").stream()
            .map(block -> new ByteArrayResource(block.getBytes(UTF_8)))
            .toArray(ByteArrayResource[]::new));
    return new ApplicationContextRunner()
        .withUserConfiguration(App.class)
        .withPropertyValues(
            yaml.getObject().entrySet().stream()
                .map(setting -> setting.getKey() + "=" + setting.getValue())
                .toArray(String[]::new))
        .withPropertyValues(database.settings())
        .withPropertyValues(
            "spring.kafka.listener.auto-startup=false", "spring.flyway.enabled=false");
  }

  private String sqlWith(String text) {
    var found = blocks("sql").stream().filter(block -> block.contains(text)).toList();
    assertThat(found).as("SQL blocks with: " + text).hasSize(1);
    return found.getFirst();
  }

  private List<String> blocks(String language) {
    return Pattern.compile(
            "^ *```" + language + "\\n(.*?)^ *```$", Pattern.MULTILINE | Pattern.DOTALL)
        .matcher(guide)
        .results()
        .map(block -> block.group(1))
        .toList();
  }

  private static String withoutIndentation(String code) {
    return code.lines().map(String::strip).collect(joining("\n", "\n", "\n"));
  }

  @SpringBootConfiguration
  @EnableAutoConfiguration
  static class App {}
}
