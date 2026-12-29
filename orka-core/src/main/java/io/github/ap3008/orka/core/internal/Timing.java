package io.github.ap3008.orka.core.internal;

import java.time.Duration;

/** How time passes for a {@link Worker}. It never says what time it is: only the store knows. */
public interface Timing {

  /**
   * Starts running an action again and again, beside the calling thread and first after one
   * interval.
   *
   * @return stops it; a run that has already started may still finish later
   */
  Runnable every(Duration interval, Runnable action);

  /** Returns after the given time. */
  void sleep(Duration duration) throws InterruptedException;
}
