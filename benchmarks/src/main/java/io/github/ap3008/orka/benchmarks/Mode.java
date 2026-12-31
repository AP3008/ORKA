package io.github.ap3008.orka.benchmarks;

import java.util.Arrays;

/** What one process measures. All but the first are chosen with a word before the size. */
enum Mode {
  /** One setup under one load, for B1 and B2. */
  COMPARISON(""),
  /** The highest load a setup sustains. */
  FIND_MAXIMUM("find-maximum"),
  /** The throughput while a setup catches up on a backlog, for B3. */
  CATCH_UP("catch-up"),
  /** One setup under one load with nothing failing, for B3. */
  STEADY("steady"),
  /** {@link EventCost}, for B3. */
  EVENT_COSTS("event-costs");

  final String word;

  Mode(String word) {
    this.word = word;
  }

  static Mode of(String word) {
    return Arrays.stream(values())
        .filter(mode -> mode.word.equals(word))
        .findFirst()
        .orElse(COMPARISON);
  }

  /** Whether A and E are compared with nothing failing, and CPU time and memory are measured. */
  boolean comparesCost() {
    return this == CATCH_UP || this == STEADY;
  }
}
