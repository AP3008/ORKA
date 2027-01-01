package io.github.ap3008.orka.demo;

import static io.github.ap3008.orka.core.testing.OrderChecker.Guarantee.G1_NO_LOSS;

import io.github.ap3008.orka.core.testing.OrderChecker;
import io.github.ap3008.orka.core.testing.OrderChecker.Event;
import io.github.ap3008.orka.core.testing.OrderChecker.Guarantee;
import io.github.ap3008.orka.core.testing.OrderChecker.Report;
import io.github.ap3008.orka.core.testing.OrderChecker.Run;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Predicate;

/**
 * The verdict on the history of apps that were killed or frozen.
 *
 * @param cutShort handler runs that a kill ended; they count as failed, even if the kill came after
 *     their effect
 */
record KillHistory(int events, Report report, long cutShort) {

  /**
   * One run of the handler in one of the apps.
   *
   * @param topic where the event came from, which may be a retry topic
   * @param worker whether a worker ran it, and not the partition's owner
   * @param finish when the process died, if the run was cut short
   * @param finishTime the same moment on PostgreSQL's clock, or null if the run was cut short
   * @param hadEffect whether it wrote to the ledger, or would have if the event wasn't there yet
   */
  record LoggedRun(
      Event event,
      String topic,
      int partition,
      String app,
      boolean worker,
      Instant start,
      Instant finish,
      Instant finishTime,
      boolean hadEffect,
      boolean succeeded) {

    boolean cutShort() {
      return finishTime == null;
    }
  }

  /**
   * An app changed who may run events, as PostgreSQL saw it.
   *
   * @param key the key whose lease changed, or null if the app raised the partition's epoch
   */
  record Claim(int partition, String key, String app, Instant time) {}

  private record Place(int partition, String key) {}

  /**
   * Judges every run. One is excluded only if, by the time it finished, another app had made the
   * last claim on its partition, or for a worker on its key. A run that was cut short always
   * counts, because nobody saw when it ended.
   *
   * @param arrivals every event sent, in the order Kafka has them
   * @throws IllegalStateException if nobody had claimed what a run needed, so that the claims can't
   *     be complete
   */
  static KillHistory judge(List<Event> arrivals, List<LoggedRun> runs, List<Claim> claims) {
    var claimants = new HashMap<Place, TreeMap<Instant, String>>();
    for (var claim : claims) {
      claimants
          .computeIfAbsent(new Place(claim.partition(), claim.key()), place -> new TreeMap<>())
          .put(claim.time(), claim.app());
    }
    return judge(
        arrivals, runs, run -> !run.app().equals(claimant(claimants, run)) && !run.cutShort());
  }

  /** Judges every run and excludes none, for an app without ORKA, where nobody makes claims. */
  static KillHistory judgeWithoutClaims(List<Event> arrivals, List<LoggedRun> runs) {
    return judge(arrivals, runs, run -> false);
  }

  private static KillHistory judge(
      List<Event> arrivals, List<LoggedRun> runs, Predicate<LoggedRun> ownershipLost) {
    var history =
        runs.stream()
            .map(run ->
                new Run(
                    run.event(),
                    run.start(),
                    run.finish(),
                    run.succeeded(),
                    ownershipLost.test(run)))
            .toList();
    return new KillHistory(
        arrivals.size(),
        OrderChecker.check(arrivals, history, Map.of(), Set.of()),
        runs.stream().filter(LoggedRun::cutShort).count());
  }

  private static String claimant(Map<Place, TreeMap<Instant, String>> claimants, LoggedRun run) {
    var place = new Place(run.partition(), run.worker() ? run.event().key() : null);
    var last = claimants.getOrDefault(place, new TreeMap<>()).floorEntry(run.finish());
    if (last == null) {
      throw new IllegalStateException("No claim before a run on partition " + run.partition());
    }
    return last.getValue();
  }

  int count(Guarantee guarantee) {
    return (int) report.violations().stream().filter(v -> v.guarantee() == guarantee).count();
  }

  /** Out of order counts every G2 and G5 violation. A lost event can cause some of them too. */
  @Override
  public String toString() {
    return "%d events sent, %d lost, %d out of order, %d repeats, %d excluded, %d cut short"
        .formatted(
            events,
            count(G1_NO_LOSS),
            report.violations().size() - count(G1_NO_LOSS),
            report.repeats(),
            report.excluded(),
            cutShort);
  }
}
