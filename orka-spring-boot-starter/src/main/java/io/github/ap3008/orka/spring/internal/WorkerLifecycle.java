package io.github.ap3008.orka.spring.internal;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;

/**
 * Starts the {@link RetryWorkers} of every listener with the application. Stops them together with
 * the listeners, so that one wait never adds to the other, and before the beans that a handler may
 * need are gone.
 */
final class WorkerLifecycle implements SmartLifecycle {

  /**
   * With {@link #GIVE_UP_WITHIN}, 9 s for all retries together. The application has to stop within
   * 10 s, and the rest of Spring needs some of that.
   */
  private static final Duration FINISH_WITHIN = Duration.ofMillis(8500);

  private static final Duration GIVE_UP_WITHIN = Duration.ofMillis(500);

  private final ObjectProvider<KafkaListenerEndpointRegistry> registries;
  private final List<Supplier<RetryWorkers<?, ?>>> starters = new ArrayList<>();
  private final List<RetryWorkers<?, ?>> started = new ArrayList<>();
  private volatile boolean running;

  WorkerLifecycle(ObjectProvider<KafkaListenerEndpointRegistry> registries) {
    this.registries = registries;
  }

  /**
   * Adds a listener. One that belongs to a lazy bean can come after the start.
   *
   * @param starter starts the listener's workers
   */
  synchronized void add(Supplier<RetryWorkers<?, ?>> starter) {
    starters.add(starter);
    if (running) {
      started.add(starter.get());
    }
  }

  @Override
  public synchronized void start() {
    starters.forEach(starter -> started.add(starter.get()));
    running = true;
  }

  @Override
  public void stop() {
    running = false;
    finish();
  }

  /** Returns at once, so that Spring stops the listeners in the meantime. */
  @Override
  public void stop(Runnable callback) {
    running = false;
    var thread =
        new Thread(
            () -> {
              try {
                finish();
              } finally {
                callback.run();
              }
            },
            "orka-shutdown");
    thread.setDaemon(true);
    thread.start();
  }

  private synchronized void finish() {
    started.forEach(RetryWorkers::stop);
    awaitEnd(FINISH_WITHIN);
    started.forEach(RetryWorkers::giveUp);
    awaitEnd(GIVE_UP_WITHIN);
    started.clear();
  }

  private void awaitEnd(Duration limit) {
    long end = System.nanoTime() + limit.toNanos();
    started.forEach(workers -> workers.awaitEnd(end));
  }

  @Override
  public boolean isRunning() {
    return running;
  }

  /** The phase of the listeners, which an application can change. */
  @Override
  public int getPhase() {
    return registries.stream()
        .mapToInt(KafkaListenerEndpointRegistry::getPhase)
        .max()
        .orElse(AbstractMessageListenerContainer.DEFAULT_PHASE);
  }
}
