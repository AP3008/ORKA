package io.github.ap3008.orka.benchmarks;

import io.github.ap3008.orka.spring.OrderedRetry;
import java.sql.SQLException;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import javax.sql.DataSource;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.ConfigurableApplicationContext;

/** G1 for setup E. Each fresh topic starts at offset zero and has only nontransactional sends. */
final class HoldSamples {
  /**
   * @param fallbacks null if they weren't counted
   * @param recovery null unless one was measured
   */
  record Summary(
      int maxHeldPerPartition,
      int peakHeld,
      long held,
      long pending,
      long lost,
      FallbackLog.Summary fallbacks,
      Recovery.Summary recovery) {}

  private final Map<Integer, BitSet> handled = new HashMap<>();
  private int peak;
  private long handledByWorkers;
  private FallbackLog fallbacks;
  private Recovery recovery;

  synchronized void watch(FallbackLog log) {
    fallbacks = log;
  }

  synchronized void watch(Recovery watched) {
    recovery = watched;
  }

  static int limit(ConfigurableApplicationContext app) {
    for (var method : app.getBean("orkaListener").getClass().getDeclaredMethods()) {
      var annotation = method.getAnnotation(OrderedRetry.class);
      if (annotation != null)
        return Integer.parseInt(
            app.getEnvironment().resolveRequiredPlaceholders(annotation.maxHeldPerPartition()));
    }
    throw new IllegalStateException("Missing ordered retry listener.");
  }

  void sample(DataSource database) {
    try (var connection = database.getConnection();
        var statement = connection.createStatement();
        var rows =
            statement.executeQuery(
                "select count(*) from orka.held_event where state = 'HELD' group by partition")) {
      while (rows.next()) observe(rows.getInt(1));
    } catch (SQLException failure) {
      throw new IllegalStateException("Could not sample held events.", failure);
    }
  }

  static Map<Integer, Set<Integer>> held(DataSource database) throws SQLException {
    var offsets = new HashMap<Integer, Set<Integer>>();
    try (var connection = database.getConnection();
        var statement = connection.createStatement();
        var rows =
            statement.executeQuery(
                "select partition, record_offset from orka.held_event where state = 'HELD'")) {
      while (rows.next())
        offsets.computeIfAbsent(rows.getInt(1), unused -> new HashSet<>()).add(rows.getInt(2));
    }
    return offsets;
  }

  synchronized void observe(int count) {
    peak = Math.max(peak, count);
  }

  /** Call it on the thread that handled the event. Only ORKA's workers handle held events. */
  synchronized void handled(int partition, long offset) {
    if (Thread.currentThread().getName().matches("orka-.*-worker-.*")) handledByWorkers++;
    handled.computeIfAbsent(partition, unused -> new BitSet()).set(Math.toIntExact(offset));
  }

  /** An offset can still be held even when Kafka hasn't saved progress past it yet. */
  synchronized Summary reconcile(
      int limit,
      Map<TopicPartition, Long> progress,
      Map<TopicPartition, Long> ends,
      Map<Integer, Set<Integer>> holds,
      long unfinished) {
    long held = 0;
    long pending = 0;
    for (var entry : ends.entrySet()) {
      var topicPartition = entry.getKey();
      int partition = topicPartition.partition();
      var done = handled.getOrDefault(partition, new BitSet());
      var stored = holds.getOrDefault(partition, Set.of());
      observe(stored.size());
      var next = progress.getOrDefault(topicPartition, 0L);
      for (int i = done.nextClearBit(0); i < entry.getValue(); i = done.nextClearBit(i + 1)) {
        if (stored.contains(i)) held++;
        else if (i >= next) pending++;
      }
    }
    if (held + pending > unfinished)
      throw new IllegalStateException("More outstanding offsets than unfinished events.");
    return new Summary(
        limit,
        peak,
        held,
        pending,
        unfinished - held - pending,
        fallbacks == null ? null : fallbacks.summary(),
        recovery == null ? null : recovery.summary(handledByWorkers + held));
  }
}
