package io.github.ap3008.orka.demo;

import static io.github.ap3008.orka.core.testing.OrderChecker.Guarantee.G1_NO_LOSS;
import static io.github.ap3008.orka.core.testing.OrderChecker.Guarantee.G2_ORDER_PER_KEY;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.test.context.TestPropertySource;

/** Shows that Spring's retry topics break G2, and that the order checker sees it. */
@TestPropertySource(properties = "demo.setup=retry-topic")
class RetryTopicTest extends OnePartitionTraffic {

  private static final Duration FAILURE = Duration.ofSeconds(5);

  /**
   * The withdrawal arrives while Sam's events still fail (0) or once they work again (5). In both
   * cases the deposit still waits in a retry topic.
   */
  @ParameterizedTest
  @ValueSource(longs = {0, 5})
  void withdrawalRunsBeforeTheDepositAndBreaksG2(long arrivalDelay) {
    var report = sendAndCheck(FAILURE, Duration.ofSeconds(arrivalDelay));

    var deposit = runsOf(SAM_DEPOSIT);
    var depositSuccess = deposit.getLast();
    var withdrawal = runsOf(SAM_WITHDRAWAL).getFirst();
    var priya = runsOf(PRIYA_DEPOSIT).getLast();
    System.out.printf(
        "TRADE-OFF: Spring retry topics with growing waits, Sam failing for %d s,"
            + " withdrawal sent %d ms after the deposit: Sam's withdrawal first ran (%s) %d ms"
            + " BEFORE his deposit succeeded on run %d. Priya's deposit finished %d ms after it"
            + " was sent. Order checker: %s%n",
        FAILURE.toSeconds(),
        millis(depositSuccess.scheduledSendTime(), withdrawal.scheduledSendTime()),
        withdrawal.succeeded() ? "and succeeded" : "and failed",
        millis(withdrawal.startTime(), depositSuccess.finishTime()),
        deposit.size(),
        millis(priya.scheduledSendTime(), priya.finishTime()),
        report.violations());

    var violations = report.violations();
    assertTrue(violations.stream().anyMatch(v -> v.guarantee() == G2_ORDER_PER_KEY));
    assertTrue(violations.stream().allMatch(v -> v.key().equals("sam")));
    assertTrue(violations.stream().noneMatch(v -> v.guarantee() == G1_NO_LOSS));
    assertTrue(priya.finishTime().isBefore(depositSuccess.finishTime()));
    assertFalse(deposit.getFirst().succeeded());
    assertTrue(depositSuccess.succeeded());
    assertFalse(usesOrka());
  }

  private static long millis(Instant from, Instant to) {
    return Duration.between(from, to).toMillis();
  }
}
