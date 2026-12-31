package io.github.ap3008.orka.benchmarks;

import io.github.ap3008.orka.demo.PaymentEvent;
import io.github.ap3008.orka.spring.OrderedRetry;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import javax.sql.DataSource;
import org.aopalliance.intercept.MethodInterceptor;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.kafka.autoconfigure.DefaultKafkaConsumerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * Counts what one event costs its consumer thread with ORKA, at the JDBC and Kafka client level.
 *
 * <p>It sends one event at a time to a listener with one partition, and counts from the poll that
 * returns the event to the next poll. That includes the regular progress save of Spring, which a
 * healthy event needs too. The handler never touches the database, so every statement is ORKA's.
 * Other threads, such as ORKA's workers, are not counted. Held events aren't retried meanwhile.
 *
 * @param progressSaves how often the consumer was told to save progress
 * @param statements how many SQL statements ran, those that set up a transaction included
 * @param transactions how many database transactions ended. A statement outside of one is its own.
 */
record EventCost(Kind kind, int progressSaves, int statements, int transactions, long micros) {

  enum Kind {
    /** The handler succeeds. */
    HEALTHY("Healthy"),
    /** The handler fails, and the event opens a hold. */
    FAILED("Failed, opens a hold"),
    /** The key is on hold, so the event is stored without running. */
    BEHIND("Behind a hold"),
    /** Like {@link #FAILED}, with the partition at 80% of its limit or more. */
    FAILED_NEAR_LIMIT("Failed, from 80% of the limit"),
    /** Like {@link #BEHIND}, with the partition at 80% of its limit or more. */
    BEHIND_NEAR_LIMIT("Behind a hold, from 80% of the limit");

    final String label;

    Kind(String label) {
      this.label = label;
    }
  }

  private static final String FAILING = "failing-";
  private static final String LIMIT = "event-cost.max-held";

  /** The app's settings and what each event cost, in the order they were sent. */
  record Run(Map<String, String> application, List<EventCost> events) {}

  /** One partition, so that every event waits for the one before it. */
  static Settings settings(String size) {
    return Settings.of(size)
        .with(Map.of("partitions", "1", "consumerThreads", "1", "failureSeconds", "0"));
  }

  /**
   * Starts an app of its own and measures it.
   *
   * @param rounds how many events of each of the first three kinds, a multiple of 4. There is a
   *     quarter as many near the limit, which is chosen so that they fit.
   */
  static Run run(Map<String, String> connections, Settings settings, int rounds) throws Exception {
    var arguments = new TreeMap<>(Runner.applicationSettings(Setup.E, settings));
    arguments.put(LIMIT, "" + (2 * rounds + 1) * 5 / 4);
    try (var app = Runner.start(App.class, new Measurement(Set.of()), connections, arguments)) {
      var events =
          new Events(
              app.getBean(Probe.class),
              app.getBean(KafkaTemplate.class),
              app.getEnvironment().getRequiredProperty("demo.topic"));
      events.send(Kind.HEALTHY, "takes over the partition");
      events.costs.clear();
      for (int i = 0; i < rounds; i++) {
        events.send(Kind.HEALTHY, "healthy-" + i);
        events.send(Kind.FAILED, FAILING + i);
        events.send(Kind.BEHIND, FAILING + i);
      }
      for (int i = rounds; i < rounds + rounds / 4; i++) {
        events.send(Kind.FAILED_NEAR_LIMIT, FAILING + i);
        events.send(Kind.BEHIND_NEAR_LIMIT, FAILING + i);
      }
      var application = Runner.settingsOf(app, Setup.E, connections.keySet());
      application.put(LIMIT, arguments.get(LIMIT));
      return new Run(application, events.costs);
    }
  }

  private static final class Events {
    final List<EventCost> costs = new ArrayList<>();
    private final Probe probe;
    private final KafkaTemplate<Object, Object> kafka;
    private final String topic;
    private long sent;

    @SuppressWarnings("unchecked")
    Events(Probe probe, KafkaTemplate<?, ?> kafka, String topic) {
      this.probe = probe;
      this.topic = topic;
      this.kafka = (KafkaTemplate<Object, Object>) kafka;
    }

    void send(Kind kind, String customer) throws Exception {
      var event = new PaymentEvent(new UUID(0, ++sent), customer, BigDecimal.TEN, sent);
      kafka.send(topic, customer, event).get(1, TimeUnit.MINUTES);
      var visit = probe.visits.poll(1, TimeUnit.MINUTES);
      if (visit == null || visit.events != 1) {
        throw new IllegalStateException("Expected one poll with one event for " + kind + ".");
      }
      costs.add(
          new EventCost(
              kind,
              visit.progressSaves,
              visit.statements,
              visit.transactions,
              visit.nanos / 1_000));
    }
  }

  /** The time between a poll that returned events and the next poll, on one consumer thread. */
  private static final class Visit {
    final int events;
    final long start = System.nanoTime();
    int progressSaves;
    int statements;
    int transactions;
    long nanos;

    Visit(int events) {
      this.events = events;
    }
  }

  /** Watches the consumer and the database connections. */
  static final class Probe implements BeanPostProcessor {
    private static final ThreadLocal<Visit> current = new ThreadLocal<>();
    private final BlockingQueue<Visit> visits = new LinkedBlockingQueue<>();

    @Override
    public Object postProcessAfterInitialization(Object bean, String name) {
      return bean instanceof DataSource database
          ? proxy(database, (method, result) -> result instanceof Connection c ? watch(c) : result)
          : bean;
    }

    private Connection watch(Connection connection) {
      return proxy(
          connection,
          (method, result) -> {
            var visit = current.get();
            if (visit != null && (method.equals("commit") || method.equals("rollback"))) {
              visit.transactions++;
            }
            return result instanceof Statement s ? watch(s, connection) : result;
          });
    }

    private Statement watch(Statement statement, Connection connection) {
      return proxy(
          statement,
          (method, result) -> {
            var visit = current.get();
            if (visit != null && method.startsWith("execute")) {
              visit.statements++;
              visit.transactions += isAutoCommit(connection) ? 1 : 0;
            }
            return result;
          });
    }

    private static boolean isAutoCommit(Connection connection) {
      try {
        return connection.getAutoCommit();
      } catch (SQLException e) {
        throw new IllegalStateException(e);
      }
    }

    <K, V> Consumer<K, V> watch(Consumer<K, V> consumer) {
      return intercept(
          consumer,
          call -> {
            var method = call.getMethod().getName();
            var visit = current.get();
            if (visit != null && method.startsWith("commit") && !method.equals("committed")) {
              visit.progressSaves++;
            }
            if (!method.equals("poll")) {
              return call.proceed();
            }
            if (visit != null) {
              visit.nanos = System.nanoTime() - visit.start;
              current.remove();
              visits.add(visit);
            }
            var records = (ConsumerRecords<?, ?>) call.proceed();
            if (!records.isEmpty()) {
              current.set(new Visit(records.count()));
            }
            return records;
          });
    }

    /** Calls the target, then lets {@code after} see the method's name and change the result. */
    private static <T> T proxy(T target, BiFunction<String, Object, Object> after) {
      return intercept(target, call -> after.apply(call.getMethod().getName(), call.proceed()));
    }

    @SuppressWarnings("unchecked")
    private static <T> T intercept(T target, MethodInterceptor advice) {
      var proxy = new ProxyFactory(target);
      proxy.addAdvice(advice);
      return (T) proxy.getProxy();
    }
  }

  /** An app with one ORKA listener, whose held events wait longer than the run takes. */
  @Configuration(proxyBeanMethods = false)
  @EnableAutoConfiguration
  static class App {

    @Bean
    static Probe probe() {
      return new Probe();
    }

    @Bean
    DefaultKafkaConsumerFactoryCustomizer watchedConsumers(Probe probe) {
      return factory -> factory.addPostProcessor(probe::watch);
    }

    @Bean
    NewTopic topic(@Value("${demo.topic}") String topic) {
      return new NewTopic(topic, 1, (short) 1);
    }

    @Bean
    Listener listener() {
      return new Listener();
    }
  }

  static class Listener {

    @OrderedRetry(initialDelay = "1h", maxDelay = "1h", maxHeldPerPartition = "${" + LIMIT + "}")
    @KafkaListener(topics = "${demo.topic}")
    void onPayment(ConsumerRecord<String, PaymentEvent> record) {
      if (record.key().startsWith(FAILING)) {
        throw new IllegalStateException("Chosen failure");
      }
    }
  }
}
