package io.github.ap3008.orka.benchmarks;

/**
 * What happened to some of the events. Every event is handled, dropped or unfinished.
 *
 * @param sent how many the schedule contained, also if Kafka never got them
 * @param handled how many had a successful run
 * @param dropped how many had none and never will, because Kafka's progress is past them and the
 *     setup keeps no failed events elsewhere. Their delay is missing from the histogram.
 * @param unfinished how many had none when the runner gave up, and might still have had one later.
 *     Their delay is missing from the histogram too.
 * @param repeats successful runs of events that had already succeeded. The run ends once no event
 *     is unfinished, so a repeat after that isn't counted.
 * @param outOfOrder how many finished their first run, successful or not, before an earlier event
 *     of their customer had its first successful run. An earlier event that never succeeded doesn't
 *     count here, because it is already in {@code dropped} or {@code unfinished}.
 * @param failedRuns runs that failed
 */
record Counts(
    long sent,
    long handled,
    long dropped,
    long unfinished,
    long repeats,
    long outOfOrder,
    long failedRuns) {}
