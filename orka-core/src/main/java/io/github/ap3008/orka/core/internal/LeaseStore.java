package io.github.ap3008.orka.core.internal;

import java.time.Duration;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/**
 * The worker's half of the store: leases on held keys, and the results of retries. Each method is
 * one transaction of its own, uses the store's own clock, and is safe to call from several threads.
 *
 * <p>Any exception means that the store failed, and that the caller can't know whether the
 * transaction took effect. Repeating a call that did take effect is harmless.
 *
 * <p>A lease is lost once its token is no longer the key's current one. An expired lease is not
 * lost until another worker claims the key, or an operator retries it or skips its event. A
 * takeover that finds a replay takes every lease of its partition away. So an event that was
 * running then stays held, whatever its result: a success isn't recorded and a failure isn't
 * counted. The key keeps the time of its next attempt, and the event runs again in its place once
 * the replay is over (ADR 0009).
 */
public interface LeaseStore {

  /**
   * A worker's claim on one held key, and the event to run now.
   *
   * @param token random, and new for each claim
   * @param event the key's oldest held event, which is the one with the lowest position
   * @param attempts how many times that event has failed, counted from the operator's last retry if
   *     there was one
   */
  @SuppressWarnings("ArrayRecordComponent")
  record Lease(
      GroupPartition partition, byte[] keyHash, UUID token, RawEvent event, int attempts) {}

  /**
   * Claims the key that has been due longest, among those of a group and topic that wait for a
   * retry, are due, have no live lease, and whose partition is not replaying. A key is due from the
   * exact time of its next attempt, and a lease is live until, not including, the time it expires.
   *
   * <p>The oldest event is looked up once the key is claimed. Until then, another worker may still
   * be finishing it.
   *
   * <p>If the answer is lost, nobody runs the claimed key until its lease expires.
   *
   * @return null if there is no such key
   */
  @Nullable Lease claim(String group, String topic, Duration length);

  /** Makes a lease expire {@code length} from now. Does nothing if the lease is lost. */
  void renew(Lease lease, Duration length);

  /**
   * Records that the lease's event is handled: wipes everything but its position (ADR 0005), and
   * lifts the hold if no held event is left for the key. Until the transaction ends, nobody else
   * can store an event for the key (ADR 0008).
   *
   * <p>If the event is already recorded, or its row is gone, no other event is touched and the
   * answer is the same as the first time. If the lease is lost, nothing changes.
   *
   * @param leaseForNext how long from now the lease lasts for the key's next event, so that it
   *     never starts under an expired lease; or null to give up the lease, with the key due at once
   * @return the same lease with the key's next event, or null if this worker is done with the key
   */
  @Nullable Lease succeeded(Lease lease, @Nullable Duration leaseForNext);

  /**
   * Records that the lease's event failed: adds one to its attempts, keeps the error, and gives up
   * the lease. If the lease is lost, nothing changes.
   *
   * @param error the class and message of the failure, at most 1,000 characters and without NUL
   *     characters; may contain customer data, so never log it
   * @param delay how long from now the key is due again; or null if it needs attention, so that no
   *     worker claims it
   */
  void failed(Lease lease, String error, @Nullable Duration delay);
}
