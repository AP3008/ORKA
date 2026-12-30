package io.github.ap3008.orka.core.testing;

import io.github.ap3008.orka.core.testing.RandomRun.Happening;
import java.time.Duration;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

/**
 * Checks many {@link RandomRun}s with consecutive seeds, several at once. The system property
 * {@code orka.random.seed} is the first seed (1 by default) and {@code orka.random.runs} is the
 * number of runs.
 *
 * <p>A failure prints its seed, its full history and the command that runs that seed again. For
 * seed 42 in memory, and on PostgreSQL:
 *
 * <pre>{@code
 * ./gradlew :orka-core:test --tests '*.RandomRunsTest' \
 *     -Dorka.random.seed=42 -Dorka.random.runs=1
 * ./gradlew :orka-store-postgres:test --tests '*.PostgresRandomRunsTest' \
 *     -Dorka.random.seed=42 -Dorka.random.runs=1
 * }</pre>
 */
public final class RandomRuns {

  private RandomRuns() {}

  /**
   * Fails if any run breaks a guarantee, or if something didn't happen in any of them. The second
   * check is left out if there are fewer runs than by default.
   *
   * @param gradleTest the Gradle task and the test class, for the command that replays a seed
   * @param impossible what can't happen on this store
   */
  public static void check(
      String gradleTest,
      int runsByDefault,
      Set<Happening> impossible,
      Function<RandomRun, RandomRunStore> store) {
    long first = Long.getLong("orka.random.seed", 1);
    long runs = Long.getLong("orka.random.runs", runsByDefault);
    var nextSeed = new AtomicLong(first);
    var failures = new ConcurrentSkipListMap<Long, Throwable>();
    var total = new EnumMap<Happening, Long>(Happening.class);
    long start = System.nanoTime();
    try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
      for (int i = 0; i < Runtime.getRuntime().availableProcessors(); i++) {
        threads.execute(() -> {
          long seed = nextSeed.getAndIncrement();
          while (seed < first + runs && failures.isEmpty()) {
            try {
              add(total, cleanRun(seed, store));
            } catch (Throwable failure) {
              failures.put(seed, failure);
            }
            seed = nextSeed.getAndIncrement();
          }
        });
      }
    }
    if (!failures.isEmpty()) {
      var failure = failures.firstEntry();
      throw new AssertionError(
          "Run this seed again with: ./gradlew "
              + gradleTest
              + " -Dorka.random.seed="
              + failure.getKey()
              + " -Dorka.random.runs=1",
          failure.getValue());
    }
    var time = Duration.ofNanos(System.nanoTime() - start);
    System.out.printf(
        "RANDOM RUNS: %d with %s, first seed %d, on Java %s, took %.1f s: %s%n",
        runs, gradleTest, first, TestVersions.java(), time.toMillis() / 1000.0, total);
    var missing = EnumSet.allOf(Happening.class);
    missing.removeAll(total.keySet());
    missing.removeAll(impossible);
    if (runs >= runsByDefault && !missing.isEmpty()) {
      throw new AssertionError("Never happened, so never tested: " + missing);
    }
  }

  private static Map<Happening, Integer> cleanRun(
      long seed, Function<RandomRun, RandomRunStore> store) {
    var result = RandomRun.of(seed, store);
    if (!result.isClean()) {
      throw new AssertionError(result);
    }
    return result.happenings();
  }

  private static void add(Map<Happening, Long> total, Map<Happening, Integer> happenings) {
    synchronized (total) {
      happenings.forEach((happening, count) -> total.merge(happening, (long) count, Long::sum));
    }
  }
}
