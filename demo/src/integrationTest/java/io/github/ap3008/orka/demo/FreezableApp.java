package io.github.ap3008.orka.demo;

import java.time.Instant;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * A {@link KillableApp} for {@link FrozenInstanceTest}. Sam's events fail for an owner and succeed
 * for a worker. The table {@code blocked} says whose runs wait for now, inside the handler.
 */
class FreezableApp {

  public static void main(String[] args) {
    KillableApp.run(args, DemoApplication.class, KillableApp.class, FreezableApp.class);
  }

  @Bean
  @Primary
  Failures samsFailures(JdbcTemplate jdbc, @Value("${demo.instance-id}") String app) {
    return new Failures() {
      @Override
      void failIfChosen(String customer, Instant start) throws InterruptedException {
        if (!customer.equals("sam")) {
          return;
        }
        while (jdbc.queryForObject(
            "select exists (select from blocked where app = ? and worker = ?)",
            Boolean.class,
            app,
            KillableApp.worker())) {
          Thread.sleep(50);
        }
        if (!KillableApp.worker()) {
          throw new IllegalStateException("Chosen failure");
        }
      }
    };
  }
}
