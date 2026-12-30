package io.github.ap3008.orka.spring.internal;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.LeaseStore;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.core.internal.Timing;
import io.github.ap3008.orka.core.internal.Worker;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.stream.IntStream;
import org.apache.commons.logging.LogFactory;
import org.jspecify.annotations.Nullable;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.scheduling.concurrent.CustomizableThreadFactory;

/**
 * The worker threads of one listener, whatever its number of topics and consumer threads. They
 * claim keys only while the listener is running and not paused.
 *
 * <p>They are daemon threads, so a handler that never returns can't keep the JVM alive.
 */
final class RetryWorkers<K, V> implements Timing {

  private static final LogAccessor LOG = new LogAccessor(LogFactory.getLog(RetryWorkers.class));
  private static final Duration CHECK_EVERY = Duration.ofSeconds(1);

  private final AbstractMessageListenerContainer<K, V> container;
  private final OrderedRetryListener<K, V> listener;
  private final LeaseStore store;
  private final ListenerSettings settings;
  private final String group;
  private final List<String> topics;
  private final CountDownLatch stopped = new CountDownLatch(1);
  private final CountDownLatch givenUp = new CountDownLatch(1);
  private final ClaimOutage claimOutage = new ClaimOutage();
  private final ScheduledThreadPoolExecutor renewals;
  private final List<Thread> threads;

  /** Starts the threads. */
  RetryWorkers(
      AbstractMessageListenerContainer<K, V> container,
      OrderedRetryListener<K, V> listener,
      LeaseStore store,
      ListenerSettings settings) {
    this.container = container;
    this.listener = listener;
    this.store = store;
    this.settings = settings;
    this.group = Objects.requireNonNull(container.getGroupId());
    this.topics = List.of(Objects.requireNonNull(container.getContainerProperties().getTopics()));

    renewals =
        new ScheduledThreadPoolExecutor(
            settings.workers(), daemons("orka-" + container.getListenerId() + "-lease-"));
    renewals.setRemoveOnCancelPolicy(true);
    var factory = daemons("orka-" + container.getListenerId() + "-worker-");
    threads =
        IntStream.range(0, settings.workers())
            .mapToObj(i -> factory.newThread(this::work))
            .toList();
    threads.forEach(Thread::start);
  }

  static CustomizableThreadFactory daemons(String prefix) {
    var factory = new CustomizableThreadFactory(prefix);
    factory.setDaemon(true);
    return factory;
  }

  /** From now on no key is claimed, and each worker ends after the event it is running. */
  void stop() {
    stopped.countDown();
  }

  /**
   * Interrupts the handlers that are still running. If that ends one, its lease is given back
   * without counting an attempt. If not, the lease is no longer renewed and soon expires.
   */
  void giveUp() {
    givenUp.countDown();
    renewals.shutdownNow();
    threads.forEach(Thread::interrupt);
  }

  /**
   * Waits until every worker has ended.
   *
   * @param end when to stop waiting, as a value of {@link System#nanoTime}
   */
  void awaitEnd(long end) {
    try {
      for (var thread : threads) {
        thread.join(Duration.ofNanos(Math.max(0, end - System.nanoTime())));
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /** Takes the topics in turn, so that none can keep the others waiting. */
  private void work() {
    KafkaUtils.setConsumerGroupId(group);
    try (var events = new EventRebuilder<>(container, listener)) {
      var watched = new WatchedStore();
      var workers =
          topics.stream()
              .map(topic ->
                  new Worker(
                      watched,
                      group,
                      topic,
                      (partition, event) -> handle(events, partition, event),
                      this,
                      settings.retries()))
              .toList();
      while (stopped.getCount() > 0) {
        boolean found = false;
        for (var worker : workers) {
          found |= round(worker);
        }
        if (!found) {
          awaitNextCheck();
        }
      }
    }
  }

  /** Whatever happens, the thread must go on. */
  private boolean round(Worker worker) {
    try {
      return worker.round();
    } catch (Throwable failure) {
      if (givenUp.getCount() > 0) {
        LOG.error(() ->
            "A retry of group %s ended with a %s. Its event runs again within about 30 seconds. The whole exception is logged at DEBUG, because it may contain customer data."
                .formatted(group, failure.getClass().getName()));
        LOG.debug(failure, "A retry ended");
      }
      return false;
    }
  }

  private void awaitNextCheck() {
    try {
      stopped.await(CHECK_EVERY.toNanos(), NANOSECONDS);
    } catch (InterruptedException e) {
      return;
    }
  }

  /**
   * Clears the interrupt flag after the handler, because it would make the store's next call fail.
   * Whether ORKA stops is never read from that flag, because a handler may have cleared it.
   */
  private void handle(EventRebuilder<K, V> events, GroupPartition partition, RawEvent event)
      throws Exception {
    if (givenUp.getCount() == 0) {
      throw new InterruptedException();
    }
    try {
      events.run(partition, event);
    } finally {
      Thread.interrupted();
    }
  }

  private boolean mayGoOn() {
    return stopped.getCount() > 0 && container.isRunning() && !container.isPauseRequested();
  }

  @Override
  public Runnable every(Duration interval, Runnable action) {
    var renewal =
        renewals.scheduleWithFixedDelay(
            action, interval.toNanos(), interval.toNanos(), NANOSECONDS);
    return () -> renewal.cancel(false);
  }

  /** Ends early if ORKA gives up. */
  @Override
  public void sleep(Duration duration) throws InterruptedException {
    if (givenUp.await(duration.toNanos(), NANOSECONDS)) {
      throw new InterruptedException();
    }
  }

  private static String rootOf(Exception failure) {
    return NestedExceptionUtils.getMostSpecificCause(failure).getClass().getName();
  }

  /**
   * Whether the workers of this listener fail to claim keys. A claim that began before the last
   * failure says nothing about now, so it doesn't end the outage.
   */
  private static final class ClaimOutage {

    private boolean lasts;
    private long lastFailure;

    /** Notes a failure. Returns false if it belongs to an outage that is already known. */
    synchronized boolean starts() {
      boolean isNew = !lasts;
      lasts = true;
      lastFailure = System.nanoTime();
      return isNew;
    }

    synchronized boolean endsWithClaimFrom(long start) {
      if (!lasts || start - lastFailure <= 0) {
        return false;
      }
      lasts = false;
      return true;
    }
  }

  /**
   * One worker's view of the store. It ends the worker's round when the listener stops or pauses,
   * and logs each outage of the database once.
   */
  private final class WatchedStore implements LeaseStore {

    private boolean successIsUnrecorded;

    /**
     * The listener's consumers must exist, because they configure a deserializer that workers share
     * with them. The claim may have waited for a connection, so the listener is checked once more,
     * and the key is given back if it has stopped or paused.
     */
    @Override
    public @Nullable Lease claim(String group, String topic, Duration length) {
      if (!mayGoOn() || !container.isChildRunning()) {
        return null;
      }
      long start = System.nanoTime();
      try {
        var lease = store.claim(group, topic, length);
        if (lease != null && !mayGoOn()) {
          store.renew(lease, Duration.ZERO);
          return null;
        }
        if (claimOutage.endsWithClaimFrom(start)) {
          LOG.info(() -> "ORKA can look for held events of group %s again.".formatted(group));
        }
        return lease;
      } catch (RuntimeException e) {
        if (claimOutage.starts()) {
          LOG.warn(() ->
              "ORKA can't look for held events of group %s, because of a %s. It tries again every second. Until then, no held event is retried. The whole exception is logged at DEBUG."
                  .formatted(group, rootOf(e)));
        }
        LOG.debug(e, "Claiming a key failed");
        return null;
      }
    }

    @Override
    public void renew(Lease lease, Duration length) {
      store.renew(lease, length);
    }

    @Override
    public @Nullable Lease succeeded(Lease lease, @Nullable Duration leaseForNext) {
      try {
        var next = store.succeeded(lease, mayGoOn() ? leaseForNext : null);
        successIsUnrecorded = false;
        return next;
      } catch (RuntimeException e) {
        if (!successIsUnrecorded) {
          LOG.warn(() ->
              "ORKA can't record that the event at position %d of %s is handled, because of a %s. It tries again every second. If the app stops before that, the event runs again. The whole exception is logged at DEBUG."
                  .formatted(lease.event().position(), lease.partition(), rootOf(e)));
        }
        successIsUnrecorded = true;
        LOG.debug(e, "Recording a success failed");
        throw e;
      }
    }

    /** After ORKA has given up, the failure is most likely its own interrupt. */
    @Override
    public void failed(Lease lease, String error, @Nullable Duration delay) {
      if (givenUp.getCount() == 0) {
        store.renew(lease, Duration.ZERO);
        return;
      }
      try {
        store.failed(lease, error, delay);
      } catch (RuntimeException e) {
        LOG.warn(() ->
            "ORKA can't record that the event at position %d of %s failed again, because of a %s. It runs again within about 30 seconds, and this attempt isn't counted. The whole exception is logged at DEBUG."
                .formatted(lease.event().position(), lease.partition(), rootOf(e)));
        LOG.debug(e, "Recording a failure failed");
      }
    }
  }
}
