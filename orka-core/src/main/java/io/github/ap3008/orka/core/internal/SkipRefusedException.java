package io.github.ap3008.orka.core.internal;

/**
 * An event was not skipped, and nothing changed. The message says why, and contains nothing from
 * the event or the operator.
 */
public final class SkipRefusedException extends RuntimeException {

  private static final long serialVersionUID = 1L;

  /** Why an event was not skipped. */
  public enum Refusal {
    BLANK_OPERATOR("the operator's name is blank"),
    BLANK_REASON("the reason is blank"),
    NOT_ON_HOLD("its key is not on hold (any more)"),
    RUNNING("a worker is running its key's oldest held event right now"),
    REPLAYING("its partition is replaying; try again when the replay is over"),
    NOT_OLDEST("it is not its key's oldest held event (any more)");

    private final String why;

    Refusal(String why) {
      this.why = why;
    }
  }

  private final Refusal refusal;

  public SkipRefusedException(Refusal refusal) {
    super("The event was not skipped: " + refusal.why);
    this.refusal = refusal;
  }

  public Refusal refusal() {
    return refusal;
  }
}
