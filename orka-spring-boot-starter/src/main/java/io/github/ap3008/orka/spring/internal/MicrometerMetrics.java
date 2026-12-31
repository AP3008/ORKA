package io.github.ap3008.orka.spring.internal;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.store.postgres.internal.PostgresHoldStore;
import io.github.ap3008.orka.store.postgres.internal.PostgresHoldStore.Held;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.HashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.ToDoubleFunction;
import org.apache.commons.logging.LogFactory;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.context.ApplicationListener;
import org.springframework.context.event.ContextRefreshedEvent;
import org.springframework.core.log.LogAccessor;

/** Registers meters per group and topic. One daemon samples all listeners after startup. */
final class MicrometerMetrics extends OrkaMetrics
    implements DisposableBean, ApplicationListener<ContextRefreshedEvent> {
  private final CompletableFuture<Void> ready = new CompletableFuture<>();
  private static final LogAccessor LOG =
      new LogAccessor(LogFactory.getLog(MicrometerMetrics.class));
  private static final String DASHBOARDS = ". Across instances use the maximum, not the sum.";
  private static final Held EMPTY = new Held("", "", 0, 0, 0, 0, 0);
  private final ScheduledExecutorService thread =
      Executors.newSingleThreadScheduledExecutor(RetryWorkers.daemons("orka-metrics-"));
  private boolean outage;

  private record Listener(String group, String topic) {}

  private final ConcurrentHashMap<Listener, Meters> listeners = new ConcurrentHashMap<>();
  private final MeterRegistry registry;

  static OrkaMetrics create(ListableBeanFactory beans) {
    var registry = beans.getBeanProvider(MeterRegistry.class).getIfUnique();
    return registry == null ? new OrkaMetrics() : new MicrometerMetrics(registry);
  }

  MicrometerMetrics(MeterRegistry registry) {
    this.registry = registry;
  }

  @Override
  public void onApplicationEvent(ContextRefreshedEvent event) {
    ready.complete(null);
  }

  @Override
  void register(String group, String topic, int limit, PostgresHoldStore store) {
    synchronized (listeners) {
      boolean first = listeners.isEmpty();
      listeners.computeIfAbsent(
          new Listener(group, topic),
          listener -> new Meters(Tags.of("group", group, "topic", topic), limit));
      if (first) {
        var unused =
            ready.thenRun(() -> {
              var unusedSchedule =
                  thread.scheduleWithFixedDelay(() -> refresh(store), 0, 30, TimeUnit.SECONDS);
            });
      }
    }
  }

  @Override
  void fallback(String group, String topic, boolean stopped) {
    var meters = listeners.get(new Listener(group, topic));
    if (meters != null) {
      meters.blocked.addAndGet(stopped ? 1 : -1);
      if (stopped) meters.fallbacks.increment();
    }
  }

  private @Nullable Meters metersFor(GroupPartition partition) {
    return listeners.get(new Listener(partition.group(), partition.topic()));
  }

  @Override
  public void started(
      GroupPartition partition, long offset, String exceptionClass, boolean attention) {
    super.started(partition, offset, exceptionClass, attention);
    var meters = metersFor(partition);
    if (meters != null) meters.started.increment();
  }

  @Override
  public void failed(
      GroupPartition partition, long offset, String exceptionClass, boolean attention) {
    super.failed(partition, offset, exceptionClass, attention);
    var meters = metersFor(partition);
    if (meters != null) meters.failure.increment();
  }

  @Override
  public void succeeded(GroupPartition partition) {
    var meters = metersFor(partition);
    if (meters != null) meters.success.increment();
  }

  @Override
  public void lifted(GroupPartition partition, Duration duration) {
    var meters = metersFor(partition);
    if (meters != null) meters.duration.record(duration);
  }

  @Override
  public void destroy() {
    thread.shutdownNow();
  }

  synchronized void refresh(PostgresHoldStore store) {
    try {
      var snapshot = new HashMap<Listener, Held>();
      for (var held : store.held()) {
        snapshot.put(new Listener(held.group(), held.topic()), held);
      }
      listeners.forEach((listener, meters) -> meters.held = snapshot.getOrDefault(listener, EMPTY));
      outage = false;
    } catch (Throwable failure) {
      if (!outage && !thread.isShutdown()) {
        LOG.warn(() ->
            "ORKA could not refresh held event metrics because of %s. It keeps the last values and tries again every 30 seconds. The whole exception is logged at DEBUG."
                .formatted(RetryWorkers.rootOf(failure)));
      }
      outage = true;
      LOG.debug(failure, "Refreshing held event metrics failed");
    }
  }

  private final class Meters {
    final Counter started, success, failure, fallbacks;
    final Timer duration;
    final AtomicInteger blocked = new AtomicInteger();

    volatile @Nullable Held held;

    private double value(ToDoubleFunction<Held> read) {
      var current = held;
      return current == null ? Double.NaN : read.applyAsDouble(current);
    }

    Meters(Tags tags, int limit) {
      Gauge.builder("orka.held.keys", this, m -> m.value(Held::waiting))
          .description("Keys on hold: waiting or needs-attention" + DASHBOARDS)
          .tags(tags)
          .tag("state", "waiting")
          .register(registry);
      Gauge.builder("orka.held.keys", this, m -> m.value(Held::attention))
          .description("Keys on hold: waiting or needs-attention" + DASHBOARDS)
          .tags(tags)
          .tag("state", "needs-attention")
          .register(registry);
      Gauge.builder("orka.held.events", this, m -> m.value(Held::events))
          .description("Events held" + DASHBOARDS)
          .tags(tags)
          .register(registry);
      Gauge.builder("orka.held.oldest.age", this, m -> m.value(Held::seconds))
          .baseUnit("seconds")
          .description("Age of the oldest held event" + DASHBOARDS)
          .tags(tags)
          .register(registry);
      Gauge.builder(
              "orka.held.limit.used", this, m -> Math.min(1.0, m.value(Held::fullest) / limit))
          .description("How full the fullest partition is" + DASHBOARDS)
          .tags(tags)
          .register(registry);
      started =
          Counter.builder("orka.holds.started")
              .description("New holds")
              .tags(tags)
              .register(registry);
      duration =
          Timer.builder("orka.hold.duration")
              .description("How long each hold lasted. Its count is the number of holds lifted.")
              .tags(tags)
              .register(registry);
      success = retries(tags, "success");
      failure = retries(tags, "failure");
      fallbacks =
          Counter.builder("orka.fallbacks")
              .description("Times a partition had to stop")
              .tags(tags)
              .register(registry);
      Gauge.builder("orka.partitions.blocked", blocked, AtomicInteger::get)
          .description("Partitions stopped right now on this instance")
          .tags(tags)
          .register(registry);
    }

    private Counter retries(Tags tags, String outcome) {
      return Counter.builder("orka.retries")
          .description("Retries that ended in success or failure")
          .tags(tags)
          .tag("outcome", outcome)
          .register(registry);
    }
  }
}
