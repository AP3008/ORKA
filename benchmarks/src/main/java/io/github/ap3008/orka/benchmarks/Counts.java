package io.github.ap3008.orka.benchmarks;

/**
 * What happened to some of the events.
 *
 * @param sent how many the schedule contained, also if Kafka never got them
 * @param handled how many had a successful run
 * @param unfinished how many had none when the run ended. Their delay is missing from the histogram
 * @param repeats successful runs of events that had already succeeded
 * @param failedRuns runs that failed
 */
record Counts(long sent, long handled, long unfinished, long repeats, long failedRuns) {}
