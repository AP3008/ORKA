package io.github.ap3008.orka.benchmarks;

import java.util.stream.Stream;

/**
 * The setups that are compared. Each one is a listener of the demo app. {@code
 * benchmarks/README.md} has the settings of each and the reasons for them.
 */
enum Setup {
  /** A plain listener with nothing failing: {@code failureSeconds} is always 0. */
  A("A", "plain", true),
  /** Spring's blocking retry with ORKA's growing delays. */
  B_GROWING("B-growing", "blocking-retry", true),
  /** Spring's blocking retry every second. */
  B_FIXED("B-fixed", "blocking-retry", true),
  /** Spring's default error handling, unchanged. */
  C("C", "plain", true),
  /** Spring's retry topics. */
  D("D", "retry-topic", false),
  /** ORKA. */
  E("E", "orka", false);

  private final String label;
  final String demoSetup;

  /**
   * Whether a failed event can only wait in its partition. Then an event without a successful run
   * is dropped once Kafka's progress is past it. The other setups keep it in another topic or in
   * the database, and may still run it.
   */
  final boolean waitsInPartition;

  Setup(String label, String demoSetup, boolean waitsInPartition) {
    this.label = label;
    this.demoSetup = demoSetup;
    this.waitsInPartition = waitsInPartition;
  }

  static Setup of(String label) {
    return Stream.of(values())
        .filter(setup -> setup.label.equals(label))
        .findFirst()
        .orElseThrow(() -> new IllegalArgumentException("Unknown setup: " + label));
  }

  /** The name on the command line and in the result files. */
  @Override
  public String toString() {
    return label;
  }
}
