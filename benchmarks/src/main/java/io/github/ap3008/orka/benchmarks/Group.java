package io.github.ap3008.orka.benchmarks;

/** What was measured for one group of customers, without the warm-up. */
record Group(Counts counts, Delays delayMicros) {}
