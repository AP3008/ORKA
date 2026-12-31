package io.github.ap3008.orka.demo;

import static io.github.ap3008.orka.demo.OnePartitionTraffic.*;

import com.zaxxer.hikari.HikariDataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.apache.kafka.clients.consumer.Consumer;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.kafka.autoconfigure.DefaultKafkaConsumerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

/**
 * Runs the demo until the chosen moment, then signals {@link CrashTest} and waits for SIGKILL.
 * {@link Failures} and {@link RunLog} run on the handler's thread, so the consumer proxy can
 * recognize the next {@code commitSync} after a failure and the data source can recognize the
 * hold's commit. A worker can stop inside the handler or when it asks for a connection to record
 * success. PostgreSQL keeps the run history across SIGKILL, including the interrupted attempt.
 */
class CrashApp {
  enum Moment {
    /** The handler failed and the owner is about to save progress. */
    BEFORE_PROGRESS,
    /** Kafka saved progress and the owner has yet to hold the event. */
    AFTER_PROGRESS,
    /** PostgreSQL committed the hold before a worker could claim it. */
    AFTER_HOLD,
    /** With the ADR 0008 safeguard off, the app holds the event before saving progress. */
    HOLD_FIRST,
    /** A worker entered the handler and has yet to write to the ledger. */
    DURING_RETRY,
    /** The retry succeeded and the worker is about to lift the hold. */
    AFTER_RETRY,
    /** Run without a forced failure or stop so the partition can recover. */
    RESTART
  }

  static final List<PaymentEvent> EVENTS =
      List.of(
          new PaymentEvent(new UUID(0, 4), "alex", BigDecimal.TEN, 1),
          SAM_DEPOSIT,
          PRIYA_DEPOSIT,
          SAM_WITHDRAWAL);

  private static final Moment moment = Moment.valueOf(System.getProperty("moment", "RESTART"));

  /** This thread saw a handler failure and is about to save progress and commit the hold. */
  private static final ThreadLocal<Boolean> failed = ThreadLocal.withInitial(() -> false);

  public static void main(String[] args) {
    var app = new SpringApplication(DemoApplication.class, CrashApp.class).run(args);
    var traffic = app.getBean(TrafficGenerator.class);
    var batch = moment == Moment.RESTART ? List.of(SAM_WITHDRAWAL) : EVENTS.subList(0, 3);
    batch.forEach(event -> traffic.send(event, Instant.now()).join());
    app.getBean(KafkaListenerEndpointRegistry.class).start();
  }

  /** Handler entry time on the PostgreSQL clock, for comparison with lease expiry. */
  private static final ThreadLocal<Timestamp> entered = new ThreadLocal<>();

  @Bean
  @Primary
  Failures chosenFailure(JdbcTemplate jdbc) {
    return new Failures() {
      @Override
      void failIfChosen(String customer, Instant start) {
        entered.set(jdbc.queryForObject("select clock_timestamp()", Timestamp.class));
        if (worker() && moment == Moment.DURING_RETRY) {
          jdbc.update(
              "insert into runs values (?,?,null,false,true,false,?)",
              EVENTS.indexOf(SAM_DEPOSIT),
              Timestamp.from(start),
              entered.get());
          stopAt(Moment.DURING_RETRY);
        }
        if (moment != Moment.RESTART && customer.equals(SAM_DEPOSIT.customer()) && !worker()) {
          throw new IllegalStateException("Chosen failure");
        }
      }
    };
  }

  private static boolean worker() {
    return Thread.currentThread().getName().contains("-worker-");
  }

  @Bean
  @Primary
  RunLog durableRuns(JdbcTemplate jdbc) {
    return new RunLog() {
      @Override
      protected void add(HandlerRun run) {
        jdbc.update(
            "insert into runs values (?,?,?,?,?,?,?)",
            run.offset(),
            Timestamp.from(run.startTime()),
            Timestamp.from(run.finishTime()),
            run.succeeded(),
            worker(),
            moment == Moment.RESTART,
            entered.get());
        failed.set(!run.succeeded());
        if (worker() && run.succeeded()) retrySucceeded.set(true);
      }
    };
  }

  /** This worker succeeded, so its next connection records the result. */
  private static final ThreadLocal<Boolean> retrySucceeded = ThreadLocal.withInitial(() -> false);

  /** The Kafka commit that HOLD_FIRST delays until PostgreSQL has committed the hold. */
  private MethodInvocation deferred;

  @Bean
  HikariDataSource dataSource(
      @Value("${spring.datasource.url}") String url,
      @Value("${spring.datasource.username}") String user,
      @Value("${spring.datasource.password}") String password) {
    var pool =
        new HikariDataSource() {
          @Override
          public Connection getConnection() throws SQLException {
            if (retrySucceeded.get()) stopAt(Moment.AFTER_RETRY);
            if (worker() && (moment == Moment.AFTER_HOLD || moment == Moment.HOLD_FIRST)) {
              waitForKill();
            }
            var connection = super.getConnection();
            if (!failed.get()) return connection;
            var proxy = new ProxyFactory(connection);
            proxy.addAdvice(
                (MethodInterceptor)
                    call -> {
                      var result = call.proceed();
                      if (call.getMethod().getName().equals("commit")) {
                        failed.remove();
                        stopAt(Moment.AFTER_HOLD);
                        if (moment == Moment.HOLD_FIRST) {
                          deferred.proceed();
                          stopAt(Moment.HOLD_FIRST);
                        }
                      }
                      return result;
                    });
            return (Connection) proxy.getProxy();
          }
        };
    pool.setJdbcUrl(url);
    pool.setUsername(user);
    pool.setPassword(password);
    return pool;
  }

  @Bean
  @SuppressWarnings("unchecked")
  DefaultKafkaConsumerFactoryCustomizer progress() {
    return factory ->
        factory.addPostProcessor(consumer -> {
          var proxy = new ProxyFactory(consumer);
          proxy.addAdvice(
              (MethodInterceptor)
                  call -> {
                    if (failed.get() && call.getMethod().getName().equals("commitSync")) {
                      stopAt(Moment.BEFORE_PROGRESS);
                      if (moment == Moment.HOLD_FIRST) {
                        deferred = call;
                        return null;
                      }
                      var result = call.proceed();
                      stopAt(Moment.AFTER_PROGRESS);
                      return result;
                    }
                    return call.proceed();
                  });
          return (Consumer) proxy.getProxy();
        });
  }

  private static void waitForKill() {
    new CompletableFuture<Void>().join();
  }

  private static void stopAt(Moment point) {
    if (moment == point) {
      System.out.println("STOP " + point);
      waitForKill();
    }
  }
}
