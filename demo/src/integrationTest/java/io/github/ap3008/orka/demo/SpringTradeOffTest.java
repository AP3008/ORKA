package io.github.ap3008.orka.demo;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

/**
 * Shows what Spring Kafka's own options give up. Sam and Priya share the only partition: Sam's
 * deposit fails, then Priya's deposit and Sam's withdrawal arrive.
 */
@SpringBootTest(properties = "demo.partitions=1")
@Import(Containers.class)
@DirtiesContext
class SpringTradeOffTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(60);
  private static final int DEPOSIT = 1;
  private static final int WITHDRAWAL = 2;

  @Autowired private TrafficGenerator generator;
  @Autowired private Failures failures;
  @Autowired private RunLog runLog;
  @Autowired private JdbcTemplate jdbc;

  /** Consumes one event first, so that no measured delay includes the consumer's start. */
  @BeforeEach
  void awaitConsumer() {
    send("alex", DEPOSIT, 10);
    awaitRun("alex", DEPOSIT);
  }

  /** Otherwise these results wouldn't show what Spring does on its own. */
  @AfterEach
  void orkaIsNotUsed() {
    assertFalse(jdbc.queryForObject("select to_regnamespace('orka') is not null", Boolean.class));
  }

  @Nested
  @TestPropertySource(properties = "demo.setup=blocking-retry")
  class BlockingRetry {

    @Test
    void keepsSamInOrderButDelaysPriya() {
      var windowStart = Instant.now();
      var windowEnd = windowStart.plusSeconds(10);
      failures.add("sam", windowStart, windowEnd, Duration.ZERO);
      send("sam", DEPOSIT, 100);
      awaitRun("sam", DEPOSIT);
      send("priya", DEPOSIT, 20);
      send("sam", WITHDRAWAL, -50);
      awaitRun("sam", WITHDRAWAL);

      var deposit = runs("sam", DEPOSIT);
      var priya = onlyRun("priya", DEPOSIT);
      var withdrawal = onlyRun("sam", WITHDRAWAL);
      var delay = delay(priya);
      var windowLeft = Duration.between(priya.scheduledSendTime(), windowEnd);
      System.out.printf(
          "TRADE-OFF: blocking retry: Priya's deposit was sent with %d ms of Sam's failure window"
              + " left and finished %d ms after it was sent. Sam's deposit took %d attempts.%n",
          windowLeft.toMillis(), delay.toMillis(), deposit.size());

      assertFalse(deposit.getFirst().succeeded());
      assertTrue(windowLeft.isPositive());
      assertTrue(withdrawal.scheduledSendTime().isBefore(windowEnd));
      assertTrue(delay.compareTo(windowLeft) >= 0);
      assertTrue(priya.succeeded());

      assertEquals(1, deposit.stream().filter(HandlerRun::succeeded).count());
      assertTrue(deposit.getLast().succeeded());
      assertTrue(withdrawal.succeeded());
      assertFalse(withdrawal.startTime().isBefore(deposit.getLast().finishTime()));
    }
  }

  @Nested
  @TestPropertySource(properties = "demo.setup=plain")
  class DefaultSettings {

    @Test
    void dropSamsDepositAndStillRunHisWithdrawal() {
      failures.add("sam", Instant.now(), Instant.MAX, Duration.ZERO);
      send("sam", DEPOSIT, 100);
      send("priya", DEPOSIT, 20);
      awaitRun("priya", DEPOSIT);
      failures.end("sam");
      send("sam", WITHDRAWAL, -50);
      awaitRun("sam", WITHDRAWAL);

      var deposit = runs("sam", DEPOSIT);
      var priya = onlyRun("priya", DEPOSIT);
      var withdrawal = onlyRun("sam", WITHDRAWAL);
      System.out.printf(
          "TRADE-OFF: default settings: Priya's deposit was sent and finished inside Sam's failure"
              + " window, %d ms after it was sent. Sam's deposit had %d attempts, %d successful."
              + " His later withdrawal succeeded: %s.%n",
          delay(priya).toMillis(),
          deposit.size(),
          deposit.stream().filter(HandlerRun::succeeded).count(),
          withdrawal.succeeded());

      assertTrue(priya.succeeded());
      assertEquals(10, deposit.size());
      assertTrue(deposit.stream().noneMatch(HandlerRun::succeeded));
      assertTrue(withdrawal.succeeded());
      assertEquals(
          List.of((long) WITHDRAWAL),
          jdbc.queryForList(
              "select sequence_number from ledger where customer = 'sam'", Long.class));
    }
  }

  private void send(String customer, int sequenceNumber, int amount) {
    var event =
        new PaymentEvent(UUID.randomUUID(), customer, BigDecimal.valueOf(amount), sequenceNumber);
    generator.send(event, Instant.now()).join();
  }

  private void awaitRun(String customer, int sequenceNumber) {
    await().atMost(TIMEOUT).until(() -> !runs(customer, sequenceNumber).isEmpty());
  }

  private List<HandlerRun> runs(String customer, int sequenceNumber) {
    return runLog.runs().stream()
        .filter(run -> run.customer().equals(customer) && run.sequenceNumber() == sequenceNumber)
        .toList();
  }

  private HandlerRun onlyRun(String customer, int sequenceNumber) {
    var runs = runs(customer, sequenceNumber);
    assertEquals(1, runs.size());
    return runs.getFirst();
  }

  private static Duration delay(HandlerRun run) {
    return Duration.between(run.scheduledSendTime(), run.finishTime());
  }
}
