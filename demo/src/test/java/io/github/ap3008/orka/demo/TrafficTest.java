package io.github.ap3008.orka.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.time.Duration;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;

class TrafficTest {

  @Test
  void sameSeedGivesTheSameEventsAndADifferentSeedDoesNot() {
    var events = traffic(1).events();

    assertEquals(10_000, events.size());
    assertEquals(events, traffic(1).events());
    assertNotEquals(events, traffic(2).events());
  }

  /** Hours of traffic would not fit in memory. */
  @Test
  void streamMakesEventsOnlyWhenAsked() {
    var hours = new Traffic(50, 100_000, Duration.ofHours(5), 1);

    assertEquals(traffic(1).events(), hours.stream().limit(10_000).toList());
  }

  @Test
  void busiestCustomerGetsItsZipfShareInSequence() {
    var sequenceNumbers =
        traffic(1).events().stream()
            .filter(event -> event.customer().equals("customer-1"))
            .map(PaymentEvent::sequenceNumber)
            .toList();

    var zipfShare = 10_000 / LongStream.rangeClosed(1, 50).mapToDouble(rank -> 1.0 / rank).sum();
    assertEquals(zipfShare, sequenceNumbers.size(), zipfShare * 0.1);
    assertEquals(
        LongStream.rangeClosed(1, sequenceNumbers.size()).boxed().toList(), sequenceNumbers);
  }

  private static Traffic traffic(long seed) {
    return new Traffic(50, 1_000, Duration.ofSeconds(10), seed);
  }
}
