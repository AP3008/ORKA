package io.github.ap3008.orka.benchmarks;

import io.github.ap3008.orka.benchmarks.Report.Range;
import io.github.ap3008.orka.demo.Kill;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.TreeMap;

/** The report of B6: what random kills did to the events of E and D. */
final class KillReport {

  private static final String SESSION_TIMEOUT =
      "spring.kafka.consumer.properties[session.timeout.ms]";

  private KillReport() {}

  static void write(Path folder) throws IOException {
    var results =
        Benchmark.resultFiles(folder).stream()
            .map(file -> Result.JSON.readValue(file, KillResult.class))
            .toList();
    var e = only(results, Setup.E);
    var d = only(results, Setup.D);
    if (!shared(e).equals(shared(d))
        || !e.outcome().finished()
        || !d.outcome().finished()
        || (e.commit().uncommittedChanges() && !e.size().equals("smoke"))) {
      throw new IllegalArgumentException(
          "Expected finished, clean runs from one commit and machine with the same settings.");
    }
    var ofE = e.outcome();
    var ofD = d.outcome();
    var text = new StringBuilder();
    text.append(
        String.format(
            Locale.ROOT,
            """
            # Lost and out-of-order events over %d random kills (B6) — %s

            Commit `%s`. One run of each setup, with seed %d.

            **ORKA (E) lost %,d of %,d events, ran %,d out of order and left %,d gaps over %d kills with SIGKILL.** But %,d of its runs repeated an event that had already succeeded, and %,d more had already had their effect when a kill cut them short, before ORKA could know. That is what “at least once” means: **a handler must cope with repeats.** Spring’s retry topics (D) lost %,d of %,d events and ran %,d out of order, but they don’t keep the order without kills either.

            | Setup | Events sent | Lost | Out of order | Gaps | Repeats | Cut short after their effect | Late runs |
            |---|---|---|---|---|---|---|---|
            """,
            ofE.kills().size(),
            Report.label(e.size()),
            e.commit().id(),
            e.traffic().seed(),
            ofE.lost(),
            ofE.sent(),
            ofE.outOfOrder(),
            ofE.gaps(),
            ofE.kills().size(),
            ofE.repeats(),
            cutAfterEffect(ofE.kills()),
            ofD.lost(),
            ofD.sent(),
            ofD.outOfOrder()));
    for (var result : List.of(e, d)) {
      var outcome = result.outcome();
      text.append(
          String.format(
              Locale.ROOT,
              "| %s | %,d | **%,d** | **%,d** | **%,d** | %,d | %,d | %s |\n",
              result.setup(),
              outcome.sent(),
              outcome.lost(),
              outcome.outOfOrder(),
              outcome.gaps(),
              outcome.repeats(),
              cutAfterEffect(outcome.kills()),
              outcome.lateRuns() == null ? "not measured" : outcome.lateRuns()));
    }
    text.append(
        """

        | Setup | Kills | Kills that cut a run short | Runs cut short | After their effect | Until traffic flows again, median (s) | Maximum (s) |
        |---|---|---|---|---|---|---|
        """);
    for (var result : List.of(e, d)) {
      var kills = result.outcome().kills();
      var flowing =
          Range.of(
              kills.stream()
                  .mapToDouble(kill ->
                      kill.millisUntilFlowing() == null
                          ? Double.POSITIVE_INFINITY
                          : kill.millisUntilFlowing() / 1000.0),
              1);
      text.append(
          String.format(
              Locale.ROOT,
              "| %s | %d | %d | %d | %d | %s | %s |\n",
              result.setup(),
              kills.size(),
              kills.stream().filter(kill -> kill.runsCut() > 0).count(),
              kills.stream().mapToInt(Kill::runsCut).sum(),
              cutAfterEffect(kills),
              flowing.number(flowing.median()),
              flowing.number(flowing.high())));
    }
    var application = e.application();
    long sessionTimeout = Long.parseLong(application.get(SESSION_TIMEOUT)) / 1000;
    text.append(
        String.format(
            Locale.ROOT,
            """

            - **Repeats** are successful runs of events that had already succeeded. A run that was cut short never counts as successful, so the table shows those that had already written to the ledger next to them. Each of these events has another run that succeeded, unless it is lost. Apart from late runs, both columns together are how many extra times an effect happened, or would have if the ledger didn’t ignore the second write.
            - **Lost** events had no successful run, late runs aside, when everything else was finished.
            - **Out of order** counts the events that started before an earlier event of their customer had succeeded. Retry topics do this by design, also without kills: a failed event waits in another topic while the later ones go on. How much of D’s number comes from the kills isn’t measured.
            - **Gaps** are successful runs whose next successful run of the same customer skipped an event. A customer whose last successful run isn’t their newest event counts as one more gap. In D this is mostly the same broken order seen from another side, so don’t add the two up. For E it also checks that repeats come in order.
            - **Late runs** finished after another app had taken over the partition or the lease. They are left out of E’s lost, out of order, gaps and repeats. For D this is not measured: the history knows who owned what from ORKA’s own tables, and D doesn’t use them. So no run of D is left out.
            - **Until traffic flows again:** from the kill until, on each of the main topic’s %s partitions, a living app has finished a run that started after the kill. Nobody else can read new events from the dead app’s partitions until Kafka gives them away, so the slowest partition shows the takeover. A partition without a new event makes this a little too long. After %d of E’s kills and %d of D’s, the next kill came before traffic flowed again. Their time includes it.
            - **The session timeout decides most of that time.** It is how long Kafka waits before it gives up on a dead app. The session timeout is %s s here and 45 s by default in Kafka’s clients. With the default, expect about %s s more. That is not measured.
            - **Retries aren’t in that time.** A customer whose held event was being retried by the killed app waits until ORKA’s lease expires, up to 30 s. In D, each retry topic has a group of its own and waits for its own takeover.
            - **The same for both:** traffic (%d events/s of %d customers), failures (1 run in %d, at random), kills, session timeout, %s consumer threads per listener in each of 2 apps, handler and machine. The handler takes %s ms before its database write and %s ms after it, so that kills can hit both sides. D has a listener for each retry topic, so it has more threads. The seed fixes the traffic, the failures and which app is killed after which wait, but not how the apps interleave. So the two runs differ in more than the setup, and one run of each doesn’t show how much the numbers vary.
            - Only the apps were killed, never Kafka or PostgreSQL.
            """,
            application.get("demo.partitions"),
            nextKillFirst(ofE.kills()),
            nextKillFirst(ofD.kills()),
            sessionTimeout,
            45 - sessionTimeout,
            e.traffic().eventsPerSecond(),
            e.traffic().customers(),
            e.runsPerFailure(),
            application.get("spring.kafka.listener.concurrency"),
            application.get("kills.work-millis"),
            application.get("kills.work-millis")));
    Files.writeString(folder.resolve("report.md"), text);
  }

  /** What must be equal for the two to be compared. */
  private static List<?> shared(KillResult result) {
    var application = new TreeMap<>(result.application());
    application.keySet().removeIf(name -> name.matches("demo\\.(setup|retry-topic\\..+)"));
    return Arrays.asList(
        result.size(),
        result.commit(),
        result.machine(),
        result.versions(),
        result.traffic(),
        result.runsPerFailure(),
        result.longestWaitMillis(),
        application,
        result.postgres(),
        result.outcome().kills().size());
  }

  private static KillResult only(List<KillResult> results, Setup setup) {
    var found = results.stream().filter(result -> result.setup() == setup).toList();
    if (results.size() != 2 || found.size() != 1) {
      throw new IllegalArgumentException("Expected one run of E and one of D.");
    }
    return found.getFirst();
  }

  private static int cutAfterEffect(List<Kill> kills) {
    return kills.stream().mapToInt(Kill::runsCutAfterEffect).sum();
  }

  private static int nextKillFirst(List<Kill> kills) {
    int count = 0;
    for (int i = 1; i < kills.size(); i++) {
      var kill = kills.get(i - 1);
      if (kill.millisUntilFlowing() == null
          || kill.time().plusMillis(kill.millisUntilFlowing()).isAfter(kills.get(i).time())) {
        count++;
      }
    }
    return count;
  }
}
