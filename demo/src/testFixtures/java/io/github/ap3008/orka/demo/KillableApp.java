package io.github.ap3008.orka.demo;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Runs the demo for {@link RandomKills}, with the failures of a {@link KillPlan} and a {@link
 * RunHistory} in PostgreSQL that survives SIGKILL.
 *
 * <p>Each statement of a run commits by itself: first that it starts, then its effect in the
 * ledger, then that it finished. So no effect goes without a row. A run killed between the last two
 * counts as cut short, although it had its effect, because ORKA never learned of it and must run
 * the event again.
 *
 * <p>{@code kills.work-millis} is how long a run takes before its effect, and again after it. A run
 * that fails does so before its effect.
 */
class KillableApp {

  public static void main(String[] args) {
    run(args, DemoApplication.class, KillableApp.class);
  }

  /** The app also dies if the test's process does, however that ends. */
  static void run(String[] args, Class<?>... sources) {
    var unused =
        ProcessHandle.of(Long.getLong("test.pid"))
            .orElseThrow()
            .onExit()
            .thenRun(() -> Runtime.getRuntime().halt(1));
    SpringApplication.run(sources, args);
  }

  /** Whether this thread is one of ORKA's workers. */
  static boolean worker() {
    return Thread.currentThread().getName().contains("-worker-");
  }

  @Bean
  @Primary
  PaymentHandler loggedHandler(
      JdbcTemplate jdbc,
      Failures failures,
      RunLog runLog,
      @Value("${demo.instance-id}") String app,
      @Value("${kills.seed}") long seed,
      @Value("${kills.work-millis:0}") long workMillis) {
    var plan = new KillPlan(seed);
    return new PaymentHandler(jdbc, failures, runLog, app) {
      @Override
      void handle(ConsumerRecord<String, PaymentEvent> record) throws InterruptedException {
        var event = record.value();
        var run =
            jdbc.queryForMap(
                """
                insert into runs (customer, sequence_number, topic, partition, app, worker)
                values (?, ?, ?, ?, ?, ?)
                returning id, (select active from failures) as may_fail,
                  (select count(*) from runs where customer = ? and sequence_number = ?) as earlier
                """,
                event.customer(),
                event.sequenceNumber(),
                record.topic(),
                record.partition(),
                app,
                worker(),
                event.customer(),
                event.sequenceNumber());
        var succeeded = false;
        try {
          Thread.sleep(workMillis);
          var earlierRuns = ((Number) run.get("earlier")).intValue();
          if ((boolean) run.get("may_fail") && plan.fails(event, earlierRuns)) {
            throw new IllegalStateException("Random failure");
          }
          super.handle(record);
          Thread.sleep(workMillis);
          succeeded = true;
        } finally {
          jdbc.update(
              """
              update runs set finished = nextval('step'), finish_time = clock_timestamp(),
                succeeded = ?
              where id = ?
              """,
              succeeded,
              run.get("id"));
        }
      }
    };
  }
}
