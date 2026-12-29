package io.github.ap3008.orka.core.internal;

import java.time.Duration;

/** Runs a test's own step right before or right after each transaction of the real store. */
class InterceptedStore implements HoldStore {

  Runnable before = () -> {};
  Runnable after = () -> {};
  private final HoldStore store;

  InterceptedStore(HoldStore store) {
    this.store = store;
  }

  @Override
  public Takeover takeOver(GroupPartition partition, long savedProgress) {
    before.run();
    var takeover = store.takeOver(partition, savedProgress);
    after.run();
    return takeover;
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
}
