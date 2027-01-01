package io.github.ap3008.orka.demo;

import io.github.ap3008.orka.demo.KillHistory.LoggedRun;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.stream.IntStream;

/**
 * What one kill of {@link RandomKills} did.
 *
 * @param time when the app was dead
 * @param runsCut runs of the handler that it cut short
 * @param runsCutAfterEffect those of them that had already written to the ledger
 * @param millisUntilFlowing how long until a living app had finished a run on every partition of
 *     the main topic, counting only runs that started after the kill. Nobody else can run events of
 *     the dead app's partitions before Kafka gives them away, so this includes the takeover. Null
 *     if a partition never had such a run.
 */
public record Kill(
    String app, Instant time, int runsCut, int runsCutAfterEffect, Long millisUntilFlowing) {

  /**
   * An app that was killed.
   *
   * @param step its place among the steps of the {@link RunHistory}
   * @param time the same moment on PostgreSQL's clock
   */
  record Death(String app, Instant step, Instant time) {}

  /**
   * Retries don't count as traffic, because neither workers nor retry topics need the partition.
   */
  static Kill of(Death death, List<LoggedRun> runs, String topic, int partitions) {
    var cut = runs.stream().filter(run -> run.cutShort() && run.app().equals(death.app())).toList();
    var traffic =
        runs.stream()
            .filter(run ->
                !run.cutShort()
                    && !run.worker()
                    && run.topic().equals(topic)
                    && run.start().isAfter(death.step()))
            .toList();
    var flowing =
        IntStream.range(0, partitions)
            .mapToObj(partition ->
                traffic.stream()
                    .filter(run -> run.partition() == partition)
                    .map(LoggedRun::finishTime)
                    .min(Instant::compareTo)
                    .orElse(Instant.MAX))
            .max(Instant::compareTo)
            .orElseThrow();
    return new Kill(
        death.app(),
        death.time(),
        cut.size(),
        (int) cut.stream().filter(LoggedRun::hadEffect).count(),
        flowing.equals(Instant.MAX) ? null : Duration.between(death.time(), flowing).toMillis());
  }
}
