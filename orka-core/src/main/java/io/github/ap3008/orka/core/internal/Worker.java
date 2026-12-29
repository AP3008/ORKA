package io.github.ap3008.orka.core.internal;

import io.github.ap3008.orka.core.internal.LeaseStore.Lease;
import java.time.Duration;
import org.jspecify.annotations.Nullable;

/**
 * Retries the held events of one consumer group and topic, one key at a time and in order. Any
 * number of workers can share a store, on any instance. It starts no threads: its user calls {@link
 * #round}, from one thread at a time.
 */
public final class Worker {

  /**
   * Runs the application's handler for a held event. Throws {@link UnreadableEventException} if the
   * event can't even be given to it.
   */
  @FunctionalInterface
  public interface Handler {
    void handle(GroupPartition partition, RawEvent event) throws Exception;
  }

  private static final Duration LEASE = Duration.ofSeconds(30);
  private static final Duration RENEW_EVERY = Duration.ofSeconds(10);
  private static final Duration RECORD_AGAIN_AFTER = Duration.ofSeconds(1);
  private static final int EVENTS_PER_ROUND = 100;

  private final LeaseStore store;
  private final String group;
  private final String topic;
  private final Handler handler;
  private final Timing timing;
  private final RetrySettings settings;

  public Worker(
      LeaseStore store,
      String group,
      String topic,
      Handler handler,
      Timing timing,
      RetrySettings settings) {
    this.store = store;
    this.group = group;
    this.topic = topic;
    this.handler = handler;
    this.timing = timing;
    this.settings = settings;
  }

  /**
   * Claims one due key and runs its held events, oldest first, until one fails, none is left, the
   * lease is lost, or 100 have run. The lease is renewed until then.
   *
   * <p>Anything the handler throws counts as a failure, except {@link OutOfMemoryError}, which is
   * passed on. If the store fails while a success is recorded, this tries again every second.
   *
   * @return false if no key was due
   * @throws RuntimeException if the store fails while a key is claimed or a failure is recorded; if
   *     that took no effect, a key that was claimed is due again when its lease expires
   * @throws InterruptedException if interrupted while waiting to record a success; the event may
   *     run again
   */
  public boolean round() throws InterruptedException {
    var claimed = store.claim(group, topic, LEASE);
    if (claimed == null) {
      return false;
    }
    var stopRenewing = timing.every(RENEW_EVERY, () -> renew(claimed));
    try {
      Lease lease = claimed;
      for (int events = 1; lease != null; events++) {
        lease = run(lease, events < EVENTS_PER_ROUND ? LEASE : null);
      }
    } finally {
      stopRenewing.run();
    }
    return true;
  }

  /**
   * A failed renewal is ignored: the next one may work, and the store checks the token anyway when
   * the result is recorded.
   */
  private void renew(Lease lease) {
    try {
      store.renew(lease, LEASE);
    } catch (RuntimeException ignored) {
      return;
    }
  }

  /** Returns the lease with the key's next event, or null if this round is over. */
  private @Nullable Lease run(Lease lease, @Nullable Duration leaseForNext)
      throws InterruptedException {
    var failure = PartitionOwner.failureOf(() -> handler.handle(lease.partition(), lease.event()));
    if (failure != null) {
      store.failed(lease, failure.error(), failure.delay(settings, lease.attempts() + 1));
      return null;
    }
    while (true) {
      try {
        return store.succeeded(lease, leaseForNext);
      } catch (RuntimeException storeFailed) {
        timing.sleep(RECORD_AGAIN_AFTER);
      }
    }
  }
}
