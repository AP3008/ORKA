package io.github.ap3008.orka.core.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import io.github.ap3008.orka.core.testing.RandomRun;
import io.github.ap3008.orka.core.testing.RandomRun.Happening;
import io.github.ap3008.orka.core.testing.RandomRuns;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** The real owner and worker in random schedules. {@link RandomRuns} says how to replay a seed. */
class RandomRunsTest {

  @Test
  void g1g2g4g5HoldInRandomRuns() {
    RandomRuns.check(
        ":orka-core:test --tests '*.RandomRunsTest'",
        10_000,
        Set.of(
            Happening.STORED_LATE,
            Happening.OTHER_COMMITTED_LATE,
            Happening.BLOCKED_BY_OPEN_TRANSACTION),
        InMemoryRandomRunStore::new);
  }

  @Test
  void seedGivesTheSameHistoryAgain() {
    var first = RandomRun.of(42, InMemoryRandomRunStore::new);

    assertEquals(first, RandomRun.of(42, InMemoryRandomRunStore::new));
    assertNotEquals(first.history(), RandomRun.of(43, InMemoryRandomRunStore::new).history());
  }
}
