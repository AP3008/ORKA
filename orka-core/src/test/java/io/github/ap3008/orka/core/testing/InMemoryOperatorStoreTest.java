package io.github.ap3008.orka.core.testing;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.LeaseStore;
import io.github.ap3008.orka.core.internal.OperatorStore;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

class InMemoryOperatorStoreTest extends OperatorStoreContract {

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
  protected OperatorStore operators() {
    return store;
  }

  @Override
  protected Optional<SkippedEvent> skippedEvent(GroupPartition partition, long position) {
    return store.skippedEvent(partition, position);
  }

  @Override
  protected void pass(Duration time) {
    now = now.plus(time);
  }
}
