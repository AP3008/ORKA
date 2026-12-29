package io.github.ap3008.orka.core.testing;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.LeaseStore;
import java.time.Instant;
import java.util.Optional;

class InMemoryLeaseStoreTest extends LeaseStoreContract {

  private Instant now = Instant.EPOCH;
  private final InMemoryHoldStore store = new InMemoryHoldStore(() -> now = now.plusNanos(1));

  @Override
  protected HoldStore holds() {
    return store;
  }

  @Override
  protected LeaseStore leases() {
    return store;
  }

  @Override
  protected Optional<HeldEvent> heldEvent(GroupPartition partition, long position) {
    return store.heldEvent(partition, position);
  }

  @Override
  protected boolean isWiped(GroupPartition partition, long position) {
    return store.isWiped(partition, position);
  }

  @Override
  protected boolean needsAttention(GroupPartition partition, byte[] keyHash) {
    return store.needsAttention(partition, keyHash);
  }
}
