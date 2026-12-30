package io.github.ap3008.orka.spring.internal;

import static java.util.concurrent.TimeUnit.HOURS;

import io.github.ap3008.orka.core.internal.OperatorStore;
import java.time.Duration;
import java.util.concurrent.ScheduledExecutorService;
import org.apache.commons.logging.LogFactory;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.core.log.LogAccessor;

/**
 * Wipes the contents of events that were skipped long enough ago (ADR 0005), once an hour. The
 * first time is right after the start, because an application that is often deployed again may
 * never run for a whole hour. Every instance does this, which is harmless.
 */
final class SkippedCleanUp {

  private static final LogAccessor LOG = new LogAccessor(LogFactory.getLog(SkippedCleanUp.class));

  private final OperatorStore store;
  private final Duration retention;
  private final ScheduledExecutorService thread;

  /**
   * Starts the clean-up.
   *
   * @param thread used for nothing else, and shut down by {@link #stop}
   */
  SkippedCleanUp(OperatorStore store, Duration retention, ScheduledExecutorService thread) {
    this.store = store;
    this.retention = retention;
    this.thread = thread;
    var unused = thread.scheduleWithFixedDelay(this::wipe, 0, 1, HOURS);
  }

  /** Doesn't wait for a clean-up that is running. */
  void stop() {
    thread.shutdownNow();
  }

  /** Never throws, because the executor would then not run it again. */
  private void wipe() {
    try {
      store.wipeSkipped(retention);
    } catch (Throwable failure) {
      if (!thread.isShutdown()) {
        LOG.warn(() ->
            "ORKA can't wipe the contents of old skipped events, because of a %s. It tries again in an hour. The whole exception is logged at DEBUG."
                .formatted(
                    NestedExceptionUtils.getMostSpecificCause(failure).getClass().getName()));
      }
      LOG.debug(failure, "Wiping skipped events failed");
    }
  }
}
