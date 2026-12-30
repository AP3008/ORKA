package io.github.ap3008.orka.core.internal;

import io.github.ap3008.orka.core.testing.HeldEvent;
import io.github.ap3008.orka.core.testing.InMemoryHoldStore;
import io.github.ap3008.orka.core.testing.RandomRun;
import io.github.ap3008.orka.core.testing.RandomRunStore;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

/** A store in memory for one random run. A test can put a broken version in front of it. */
final class InMemoryRandomRunStore implements RandomRunStore {

  private static final GroupPartition PARTITION = new GroupPartition("payments", "transfers", 0);

  private final InMemoryHoldStore memory;
  private final InterceptedStore store;

  InMemoryRandomRunStore(RandomRun run) {
    this(run, InterceptedStore::new);
  }

  InMemoryRandomRunStore(RandomRun run, Function<InMemoryHoldStore, InterceptedStore> version) {
    memory = new InMemoryHoldStore(run.clock());
    store = version.apply(memory);
  }

  @Override
  public GroupPartition partition() {
    return PARTITION;
  }

  @Override
  public HoldStore holdStore() {
    return store;
  }

  @Override
  public LeaseStore leaseStore() {
    return store;
  }

  @Override
  public OperatorStore operatorStore() {
    return memory;
  }

  @Override
  public Set<ByteBuffer> holds() {
    return memory.holds(PARTITION);
  }

  @Override
  public Set<ByteBuffer> holdsThatNeedAttention() {
    return memory.holdsThatNeedAttention(PARTITION);
  }

  @Override
  public List<HeldEvent> heldEvents() {
    return memory.heldEvents(PARTITION);
  }
}
