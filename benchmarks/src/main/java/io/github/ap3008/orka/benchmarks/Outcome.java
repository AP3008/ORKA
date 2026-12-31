package io.github.ap3008.orka.benchmarks;

/**
 * Everything one run measured.
 *
 * @param generatorBehindMicros how late the generator sent the measured events. If this is large,
 *     the setup didn't get the planned load. The delays include it.
 * @param failedSends events that never reached Kafka. They are unfinished too.
 * @param gaveUp whether the run ended with unfinished events because the drain limit was over
 * @param warmUp the events that were scheduled during the warm-up, of all customers
 */
record Outcome(
    Delays generatorBehindMicros,
    long failedSends,
    boolean gaveUp,
    Counts warmUp,
    Group healthy,
    Group failing,
    HoldSamples.Summary holds) {}
