package io.github.ap3008.orka.core.testing;

import static java.util.stream.Collectors.groupingBy;
import static java.util.stream.Collectors.toList;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Judges a finished test or benchmark: did every event run, and did each key's events run in order?
 */
public final class OrderChecker {

  /** What a violation breaks. */
  public enum Guarantee {
    G1_NO_LOSS,
    G2_ORDER_PER_KEY,
    G5_REPEATS_IN_ORDER
  }

  /**
   * One event, identified by its key and a number that is unique within that key. The number says
   * nothing about order. Give each event without a key a key of its own, because it has no order to
   * protect.
   */
  public record Event(String key, long number) {}

  /**
   * One run of the handler. A run cut short by a crash did not succeed, and finished when the
   * process died.
   *
   * @param ownershipLost whether the process had lost its partition or lease by the time the run
   *     finished
   */
  public record Run(
      Event event, Instant start, Instant finish, boolean succeeded, boolean ownershipLost) {

    public Run {
      if (finish.isBefore(start)) {
        throw new IllegalArgumentException("Run finishes before it starts: " + event);
      }
    }
  }

  /**
   * One broken guarantee.
   *
   * @param events for G1, the lost event; for G2, the event that ran early, then the earlier event
   *     that finished last or never; for G5, the two runs in a row with a gap between them, or the
   *     last run and the newest event that should have followed it
   */
  public record Violation(Guarantee guarantee, String key, List<Event> events) {}

  /**
   * The verdict.
   *
   * @param repeats successful runs of events that had already succeeded
   * @param excluded runs left out because the process had lost its partition or lease
   */
  public record Report(List<Violation> violations, int repeats, int excluded) {}

  private record Moment(Instant time, int position) implements Comparable<Moment> {

    static final Moment NEVER = new Moment(Instant.MAX, Integer.MAX_VALUE);

    private static final Comparator<Moment> ORDER =
        Comparator.comparing(Moment::time).thenComparingInt(Moment::position);

    @Override
    public int compareTo(Moment other) {
      return ORDER.compare(this, other);
    }

    Moment orEarlier(Moment other) {
      return compareTo(other) <= 0 ? this : other;
    }
  }

  private final Map<Event, Integer> indexes = new HashMap<>();
  private final Map<Event, Instant> skipped;
  private final Set<Event> held;
  private final List<Violation> violations = new ArrayList<>();
  private int repeats;

  private OrderChecker(Map<Event, Instant> skipped, Set<Event> held) {
    this.skipped = skipped;
    this.held = held;
  }

  /**
   * Checks one history.
   *
   * @param arrivals every event once, with each key's events in arrival order
   * @param history every run of the handler; where two times are equal, the run listed first counts
   *     as the earlier one
   * @param skipped the events an operator skipped, and when
   * @param held the events still held when the history ends
   * @throws IllegalArgumentException if an event arrives twice, or is used without having arrived
   */
  public static Report check(
      List<Event> arrivals, List<Run> history, Map<Event, Instant> skipped, Set<Event> held) {
    var keys = arrivals.stream().collect(groupingBy(Event::key, LinkedHashMap::new, toList()));
    var checker = new OrderChecker(skipped, held);
    keys.values().forEach(checker::index);
    skipped.keySet().forEach(checker::requireArrived);
    held.forEach(checker::requireArrived);
    history.forEach(run -> checker.requireArrived(run.event()));

    var runs =
        history.stream()
            .filter(run -> !run.ownershipLost())
            .collect(groupingBy(run -> run.event().key()));
    keys.forEach((key, events) -> {
      var keyRuns = runs.getOrDefault(key, List.of());
      checker.checkFirstRuns(events, keyRuns);
      checker.checkRepeats(events, keyRuns);
    });

    int excluded = (int) history.stream().filter(Run::ownershipLost).count();
    return new Report(List.copyOf(checker.violations), checker.repeats, excluded);
  }

  private void index(List<Event> events) {
    for (int i = 0; i < events.size(); i++) {
      if (indexes.put(events.get(i), i) != null) {
        throw new IllegalArgumentException("Event arrives twice: " + events.get(i));
      }
    }
  }

  private void requireArrived(Event event) {
    if (!indexes.containsKey(event)) {
      throw new IllegalArgumentException("Event never arrived: " + event);
    }
  }

  private void checkFirstRuns(List<Event> events, List<Run> runs) {
    var firstStart = new Moment[events.size()];
    var done = new Moment[events.size()];
    Arrays.fill(firstStart, Moment.NEVER);
    Arrays.setAll(
        done,
        i -> {
          var skip = skipped.get(events.get(i));
          return skip == null ? Moment.NEVER : new Moment(skip, -1);
        });
    for (int position = 0; position < runs.size(); position++) {
      var run = runs.get(position);
      int i = indexes.get(run.event());
      firstStart[i] = firstStart[i].orEarlier(new Moment(run.start(), position));
      if (run.succeeded()) {
        done[i] = done[i].orEarlier(new Moment(run.finish(), position));
      }
    }

    int lastDone = 0;
    for (int i = 0; i < events.size(); i++) {
      var event = events.get(i);
      if (done[i].equals(Moment.NEVER) && !held.contains(event)) {
        report(Guarantee.G1_NO_LOSS, event);
      }
      if (i > 0 && done[lastDone].compareTo(firstStart[i]) > 0) {
        report(Guarantee.G2_ORDER_PER_KEY, event, events.get(lastDone));
      }
      if (done[i].compareTo(done[lastDone]) > 0) {
        lastDone = i;
      }
    }
  }

  private void checkRepeats(List<Event> events, List<Run> runs) {
    var successes =
        runs.stream().filter(Run::succeeded).sorted(Comparator.comparing(Run::finish)).toList();
    if (successes.isEmpty()) {
      return;
    }
    repeats += successes.size() - (int) successes.stream().map(Run::event).distinct().count();

    for (int i = 1; i < successes.size(); i++) {
      var previous = successes.get(i - 1).event();
      var next = successes.get(i);
      int from = indexes.get(previous) + 1;
      int to = indexes.get(next.event());
      if (from < to
          && !events.subList(from, to).stream()
              .allMatch(between -> skippedBy(between, next.start()))) {
        report(Guarantee.G5_REPEATS_IN_ORDER, previous, next.event());
      }
    }

    var last = successes.get(successes.size() - 1).event();
    int newest = events.size() - 1;
    while (newest > indexes.get(last)
        && (skipped.containsKey(events.get(newest)) || held.contains(events.get(newest)))) {
      newest--;
    }
    if (newest > indexes.get(last)) {
      report(Guarantee.G5_REPEATS_IN_ORDER, last, events.get(newest));
    }
  }

  private boolean skippedBy(Event event, Instant time) {
    var skip = skipped.get(event);
    return skip != null && !skip.isAfter(time);
  }

  private void report(Guarantee guarantee, Event... events) {
    violations.add(new Violation(guarantee, events[0].key(), List.of(events)));
  }
}
