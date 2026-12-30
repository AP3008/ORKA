package io.github.ap3008.orka.core.testing;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import java.time.Duration;
import java.util.Optional;

class InMemoryHoldStoreTest extends HoldStoreOwnerContract {

  private final InMemoryHoldStore store = new InMemoryHoldStore();

  @Override
  protected HoldStore store() {
    return store;
  }

  @Override
  protected void finish(GroupPartition partition, long position) {
    store.finish(partition, position);
  }

  @Override
  protected void skip(GroupPartition partition, long position) {
    store.skip(partition, position);
  }

  @Override
  protected Optional<HeldEvent> heldEvent(GroupPartition partition, long position) {
    return store.heldEvent(partition, position);
  }

  @Override
  protected Duration firstRetry(GroupPartition partition, byte[] keyHash) {
    return store.firstRetry(partition, keyHash);
  }
}
