package io.github.ap3008.orka.spring;

/**
 * ORKA didn't do what an operator asked for, and nothing changed. The message says why. It contains
 * nothing from the event, its key or the operator, so an endpoint can show it.
 */
public final class OrkaRefusedException extends RuntimeException {

  private static final long serialVersionUID = 1L;

  /**
   * ORKA creates this itself. The constructor is public for tests with a fake {@link
   * OrkaOperations}.
   *
   * @param message says what was refused and why, without any customer data
   */
  public OrkaRefusedException(String message) {
    super(message);
  }
}
