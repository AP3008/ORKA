package io.github.ap3008.orka.core.internal;

/**
 * ORKA can't tell that an event is handled or held, because progress or the store failed, or it
 * can't hold the event, because the partition is at its limit. The event is not done: the same
 * event must be offered again, before any later one.
 */
public final class FallbackException extends RuntimeException {

  private static final long serialVersionUID = 1L;

  FallbackException(String message) {
    super(message);
  }

  FallbackException(String message, Throwable cause) {
    super(message, cause);
  }
}
