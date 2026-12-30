package io.github.ap3008.orka.spring.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.core.internal.RetrySettings;
import io.github.ap3008.orka.core.testing.InMemoryHoldStore;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.AcknowledgingConsumerAwareMessageListener;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;

/** What the worker threads of a listener do with its settings, without a Kafka or a database. */
@Timeout(60)
class RetryWorkersSettingsTest {

  private static final GroupPartition PARTITION = new GroupPartition("orders", "payments", 0);
  private static final Duration SOON = Duration.ofNanos(1);
  private static final int KEYS = 6;

  private final InMemoryHoldStore store = new InMemoryHoldStore();

  /** While both workers are in the handler, the listener has no third thread that could retry. */
  @Test
  void neverRunsMoreRetriesAtOnceThanItHasWorkers() throws Exception {
    var bothRun = new CountDownLatch(2);
    var release = new CountDownLatch(1);
    var allHandled = new CountDownLatch(KEYS);
    var running = new AtomicInteger();
    var most = new AtomicInteger();
    var threads = ConcurrentHashMap.<Thread>newKeySet();
    holdKeys();

    var workers =
        start(
            new ListenerSettings(new RetrySettings(SOON, SOON, 100, 100), 2),
            record -> {
              threads.add(Thread.currentThread());
              most.accumulateAndGet(running.incrementAndGet(), Math::max);
              bothRun.countDown();
              await(release);
              running.decrementAndGet();
              allHandled.countDown();
            });
    try {
      await(bothRun);
      assertThat(workerThreads()).isEqualTo(threads).hasSize(2);
      release.countDown();
      await(allHandled);
    } finally {
      workers.stop();
      workers.giveUp();
    }

    assertThat(most).hasValue(2);
    assertThat(threads).hasSize(2);
  }

  /** The first run counts, so with 3 attempts a key is retried twice. */
  @Test
  void stopsRetryingAfterTheAttemptsOfItsListener() throws Exception {
    var retries = new AtomicInteger();
    var lastFailed = new CountDownLatch(2 * KEYS);
    holdKeys();

    var workers =
        start(
            new ListenerSettings(new RetrySettings(SOON, SOON, 3, 100), 1),
            record -> {
              retries.incrementAndGet();
              lastFailed.countDown();
              throw new IllegalStateException("boom");
            });
    try {
      await(lastFailed);
    } finally {
      workers.stop();
      workers.awaitEnd(System.nanoTime() + TimeUnit.SECONDS.toNanos(30));
    }

    assertThat(store.holdsThatNeedAttention(PARTITION)).hasSize(KEYS);
    assertThat(retries).hasValue(2 * KEYS);
  }

  private void holdKeys() {
    long epoch = store.raiseEpoch(PARTITION);
    store.takeOver(PARTITION, epoch, 0);
    for (int i = 0; i < KEYS; i++) {
      var key = ("customer " + i).getBytes(UTF_8);
      store.hold(
          PARTITION,
          epoch,
          key,
          new RawEvent(i, 0, "CreateTime", null, key, key, List.of()),
          "boom",
          Duration.ZERO);
    }
  }

  private static Set<Thread> workerThreads() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(thread -> thread.getName().startsWith("orka-limited-worker-"))
        .collect(Collectors.toSet());
  }

  private static void await(CountDownLatch latch) {
    try {
      assertThat(latch.await(30, TimeUnit.SECONDS)).isTrue();
    } catch (InterruptedException e) {
      throw new AssertionError(e);
    }
  }

  private RetryWorkers<String, String> start(
      ListenerSettings settings, Consumer<ConsumerRecord<String, String>> handler) {
    var properties = new ContainerProperties("payments");
    properties.setGroupId("orders");
    properties.setMessageListener(
        (AcknowledgingConsumerAwareMessageListener<String, String>)
            (record, acknowledgment, consumer) -> handler.accept(record));
    var container = new RunningContainer(consumers(), properties);
    container.setBeanName("limited");
    var listener = OrderedRetryListener.wrap(container, "handle", store, settings.retries());
    return new RetryWorkers<>(container, listener, store, settings);
  }

  @SuppressWarnings("unchecked")
  private static ConsumerFactory<String, String> consumers() {
    var proxy =
        new ProxyFactory(
            new DefaultKafkaConsumerFactory<>(
                Map.of(), new StringDeserializer(), new StringDeserializer()));
    proxy.setProxyTargetClass(true);
    return (ConsumerFactory<String, String>) proxy.getProxy();
  }

  /** Workers retry only while the listener's consumers run. */
  private static final class RunningContainer
      extends ConcurrentMessageListenerContainer<String, String> {

    RunningContainer(ConsumerFactory<String, String> consumers, ContainerProperties properties) {
      super(consumers, properties);
    }

    @Override
    public boolean isRunning() {
      return true;
    }

    @Override
    public boolean isChildRunning() {
      return true;
    }
  }
}
