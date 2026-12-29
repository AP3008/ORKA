package io.github.ap3008.orka.core.internal;

/**
 * A handler throws this when the event's bytes can't be read, or can't be converted to what the
 * application's handler takes. It would fail the same way every time, so its key needs attention
 * without a retry (ADR 0006). The stored error is the cause's.
 */
public final class UnreadableEventException extends Exception {

  private static final long serialVersionUID = 1L;

  public UnreadableEventException(Throwable cause) {
    super(cause);
  }
}
