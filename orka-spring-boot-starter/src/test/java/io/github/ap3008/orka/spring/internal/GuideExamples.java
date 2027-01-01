package io.github.ap3008.orka.spring.internal;

import com.zaxxer.hikari.HikariDataSource;
import io.github.ap3008.orka.spring.HeldKey;
import io.github.ap3008.orka.spring.OrderedRetry;
import io.github.ap3008.orka.spring.OrkaDataSource;
import io.github.ap3008.orka.spring.OrkaOperations;
import java.util.List;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/** This and the other classes of this file are the Java code of {@code docs/guide.md}. */
record Order(String id) {}

record Refund(String id) {}

record Payment(String id, String customerId, long cents) {}

@Component
class ShippingListener {

  @OrderedRetry
  @KafkaListener(topics = "orders", groupId = "shipping")
  void handle(Order order) {
    prepareParcel(order);
  }

  void prepareParcel(Order order) {}
}

@Component
class RefundListener {

  @OrderedRetry(maxAttempts = "${refunds.max-attempts}", maxDelay = "5m")
  @KafkaListener(topics = "refunds", groupId = "balances")
  void handle(Refund refund) {
    payBack(refund);
  }

  void payBack(Refund refund) {}
}

@Component
class BalanceListener {

  private final JdbcTemplate jdbc;

  BalanceListener(JdbcTemplate jdbc) {
    this.jdbc = jdbc;
  }

  @Transactional(rollbackFor = Exception.class)
  @OrderedRetry
  @KafkaListener(topics = "payments", groupId = "balances")
  public void handle(Payment payment) {
    int added =
        jdbc.update(
            "insert into handled_payment (id) values (?) on conflict do nothing", payment.id());
    if (added == 1) {
      jdbc.update(
          "update balance set cents = cents + ? where customer_id = ?",
          payment.cents(),
          payment.customerId());
    }
  }
}

@Configuration
class OrkaDatabaseConfiguration {

  @Bean(defaultCandidate = false)
  @OrkaDataSource
  @ConfigurationProperties("orka-database")
  HikariDataSource orkaDataSource() {
    return new HikariDataSource();
  }
}

@Component
class Holds {

  private final OrkaOperations orka;

  Holds(OrkaOperations orka) {
    this.orka = orka;
  }

  List<HeldKey> needingAttention(@Nullable String lastId) {
    return orka.list("balances", "payments", true, lastId, 50);
  }

  void retry(String id) {
    orka.retry(id);
  }

  int retryAll() {
    return orka.retryAll("balances", "payments");
  }

  void skipOldest(String id, long oldestPosition, String operator, String reason) {
    orka.skip(id, oldestPosition, operator, reason);
  }

  boolean nothingIsHeld() {
    return orka.list("balances", "payments", false, null, 1).isEmpty();
  }
}
