package io.github.ap3008.orka.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import org.junit.jupiter.api.Test;

/** What one seed decides. Needs no container. */
class KillPlanTest {

  private static final KillPlan PLAN = new KillPlan(42);

  @Test
  void theSeedDecidesTheKills() {
    assertEquals(PLAN.kills(100), new KillPlan(42).kills(100));
    assertNotEquals(PLAN.kills(100), new KillPlan(43).kills(100));
  }

  @Test
  void killsHitBothInstancesWithinFiveSeconds() {
    var kills = PLAN.kills(100);

    assertEquals(100, kills.size());
    assertEquals(2, kills.stream().map(KillPlan.Kill::instance).distinct().count());
    assertTrue(kills.stream().allMatch(kill -> kill.after().compareTo(Duration.ofSeconds(5)) < 0));
  }

  @Test
  void aboutOneRunInTenFailsWhetherItIsTheFirstOrARetry() {
    var events = PLAN.traffic().stream().limit(20_000).toList();
    for (int earlierRuns : new int[] {0, 1, 2}) {
      var failed = events.stream().filter(event -> PLAN.fails(event, earlierRuns)).count();
      assertTrue(failed > 1_800 && failed < 2_200, "failed " + failed);
    }
  }

  @Test
  void aFailedRunDoesNotDecideTheNextOne() {
    var failed =
        PLAN.traffic().stream().limit(20_000).filter(event -> PLAN.fails(event, 0)).toList();
    var failedAgain = failed.stream().filter(event -> PLAN.fails(event, 1)).count();

    assertTrue(failedAgain > 100 && failedAgain < 300, "failed again " + failedAgain);
  }

  @Test
  void trafficHasFiftyCustomersAndComesFromTheSeed() {
    var events = PLAN.traffic().stream().limit(20_000).toList();

    assertEquals(50, events.stream().map(PaymentEvent::customer).distinct().count());
    assertEquals(events, new KillPlan(42).traffic().stream().limit(20_000).toList());
    assertNotEquals(events, new KillPlan(43).traffic().stream().limit(20_000).toList());
  }
}
