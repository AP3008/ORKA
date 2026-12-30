package io.github.ap3008.orka.benchmarks;

/** The setups that are compared. Each one is a listener of the demo app. */
enum Setup {
  /** A plain listener with nothing failing: {@code failureSeconds} is always 0. */
  A("plain", false),
  /** ORKA. */
  E("orka", true);

  final String demoSetup;
  final boolean fails;

  Setup(String demoSetup, boolean fails) {
    this.demoSetup = demoSetup;
    this.fails = fails;
  }
}
