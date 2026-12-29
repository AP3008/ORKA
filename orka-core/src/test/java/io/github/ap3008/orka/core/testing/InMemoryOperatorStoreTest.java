package io.github.ap3008.orka.core.testing;

import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.LeaseStore;
import io.github.ap3008.orka.core.internal.OperatorStore;
import java.time.Instant;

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
}
