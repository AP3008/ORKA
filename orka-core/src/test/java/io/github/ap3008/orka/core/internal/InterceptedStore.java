package io.github.ap3008.orka.core.internal;

import io.github.ap3008.orka.core.testing.InMemoryHoldStore;
import java.time.Duration;

/** Runs a test's own step right before or right after each transaction of the real store. */
class InterceptedStore implements HoldStore, LeaseStore {

  Runnable before = () -> {};
  Runnable after = () -> {};
  private final InMemoryHoldStore store;

  InterceptedStore(InMemoryHoldStore store) {
    this.store = store;
  }

  @Override
  public long raiseEpoch(GroupPartition partition) {
    before.run();
    long epoch = store.raiseEpoch(partition);
    after.run();
    return epoch;
  }

  @Override
  public Takeover takeOver(GroupPartition partition, long epoch, long savedProgress) {
    before.run();
    var takeover = store.takeOver(partition, epoch, savedProgress);
    after.run();
    return takeover;
  }

  @Override
  public void endReplay(GroupPartition partition, long epoch) {
    before.run();
    store.endReplay(partition, epoch);
    after.run();
  }

  @Override
  public Count count(GroupPartition partition, long epoch, byte[] keyHash, RawEvent event) {
    before.run();
    var count = store.count(partition, epoch, keyHash, event);
    after.run();
    return count;
  }

  @Override
  public boolean append(GroupPartition partition, long epoch, byte[] keyHash, RawEvent event) {
    before.run();
    boolean stored = store.append(partition, epoch, keyHash, event);
    after.run();
    return stored;
  }

  @Override
  public void hold(
      GroupPartition partition,
      long epoch,
      byte[] keyHash,
      RawEvent event,
      String error,
      Duration firstRetry) {
    before.run();
    store.hold(partition, epoch, keyHash, event, error, firstRetry);
    after.run();
  }

  @Override
  public Lease claim(String group, String topic, Duration length) {
    before.run();
    var lease = store.claim(group, topic, length);
    after.run();
    return lease;
  }

  @Override
  public void renew(Lease lease, Duration length) {
    before.run();
    store.renew(lease, length);
    after.run();
  }

  @Override
  public Lease succeeded(Lease lease, Duration leaseForNext) {
    before.run();
    var next = store.succeeded(lease, leaseForNext);
    after.run();
    return next;
  }

  @Override
  public void failed(Lease lease, String error, Duration delay) {
    before.run();
    store.failed(lease, error, delay);
    after.run();
  }
}
