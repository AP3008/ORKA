package io.github.ap3008.orka.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.test.context.TestPropertySource;

/** The same traffic that breaks G2 in {@link RetryTopicTest}, with ORKA. */
@TestPropertySource(properties = "demo.setup=orka")
class OrkaListenerTest extends OnePartitionTraffic {

  /**
   * G2 and G3. Priya's event lies behind Sam's failed deposit and before his withdrawal, so if hers
   * finishes first, his events were held instead of stopping the partition.
   */
  @Test
  void holdsSamsEventsAndRunsThemInOrderWithoutDelayingPriya() {
    assertEquals(List.of(), sendAndCheck(Duration.ofSeconds(5), Duration.ZERO).violations());

    var deposit = runsOf(SAM_DEPOSIT);
    var priya = runsOf(PRIYA_DEPOSIT);
    var withdrawal = runsOf(SAM_WITHDRAWAL);
    assertFalse(deposit.getFirst().succeeded());
    assertTrue(deposit.getLast().succeeded());
    assertEquals(1, priya.size());
    assertTrue(priya.getFirst().finishTime().isBefore(deposit.getLast().startTime()));
    assertEquals(1, withdrawal.size());
    assertFalse(withdrawal.getFirst().startTime().isBefore(deposit.getLast().finishTime()));
    assertTrue(usesOrka());
  }
}
