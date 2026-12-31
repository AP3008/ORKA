package io.github.ap3008.orka.benchmarks;

import java.util.HashMap;
import java.util.Map;

/**
 * Measures the throughput while a setup catches up on a backlog that Kafka has before the listeners
 * start.
 *
 * <p>The window opens once the warm-up's share of the events is handled, and closes when the first
 * partition runs empty. So every consumer thread has work all the time. Without that end, the
 * partition with the busiest customer would decide the result alone. The rule and the backlog are
 * the same for every setup.
 */
final class Backlog {

  /**
   * @param events the size of the backlog
   * @param windowEvents how many events were handled in the window
   * @param shortestWindowMillis a window shorter than this means nothing
   */
  record Summary(long events, long windowEvents, long windowMillis, long shortestWindowMillis) {

    boolean tooShort() {
      return windowEvents <= 0 || windowMillis < Math.max(1, shortestWindowMillis);
    }

    double eventsPerSecond() {
      return 1000.0 * windowEvents / windowMillis;
    }
  }

  private final Map<Integer, Long> left = new HashMap<>();
  private final long events;
  private final long warmUpEvents;
  private final long shortestWindowMillis;
  private long handled;
  private long openedAt;
  private Summary summary;

  /**
   * @param eventsByPartition what Kafka has
   */
  Backlog(Map<Integer, Long> eventsByPartition, Settings settings) {
    left.putAll(eventsByPartition);
    events = eventsByPartition.values().stream().mapToLong(Long::longValue).sum();
    warmUpEvents =
        events * settings.warmUpSeconds() / (settings.warmUpSeconds() + settings.measuredSeconds());
    shortestWindowMillis = settings.measuredSeconds() * 100L;
  }

  /** Notes the first success of an event. */
  synchronized void handled(int partition, long nanoTime) {
    if (summary != null) {
      return;
    }
    handled++;
    if (handled == warmUpEvents) {
      openedAt = nanoTime;
    }
    if (left.merge(partition, -1L, Long::sum) == 0) {
      var open = handled > warmUpEvents;
      summary =
          new Summary(
              events,
              open ? handled - warmUpEvents : 0,
              open ? (nanoTime - openedAt) / 1_000_000 : 0,
              shortestWindowMillis);
    }
  }

  /** Null until the first partition is empty. */
  synchronized Summary summary() {
    return summary;
  }
}
