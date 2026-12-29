package io.github.ap3008.orka.core.testing;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.PartitionLostException;
import io.github.ap3008.orka.core.internal.RawEvent;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/** A {@link HoldStore} for tests. It outlives the owners that use it, like a database. */
public final class InMemoryHoldStore implements HoldStore {

  private static final class Partition {
    long epoch;

    /** The first retry delay of each hold, by key hash. */
    final Map<ByteBuffer, Duration> holds = new HashMap<>();

    /** By position. A handled event is empty, because its contents are wiped. */
    final TreeMap<Long, Optional<HeldEvent>> events = new TreeMap<>();
  }

  private final Map<GroupPartition, Partition> partitions = new HashMap<>();

  @Override
  public synchronized Takeover takeOver(GroupPartition id, long savedProgress) {
    var partition = partition(id);
    partition.epoch++;
    return new Takeover(
        partition.epoch,
        partition.holds.keySet().stream().map(ByteBuffer::array).toList(),
        Set.copyOf(partition.events.tailMap(savedProgress).keySet()));
  }

  @Override
  public synchronized boolean append(
      GroupPartition id, long epoch, byte[] keyHash, RawEvent event) {
    var partition = checkEpoch(id, epoch);
    if (partition.events.containsKey(event.position())) {
      return true;
    }
    if (!partition.holds.containsKey(ByteBuffer.wrap(keyHash))) {
      return false;
    }
    store(partition, new HeldEvent(keyHash, event, 0, null));
    return true;
  }

  @Override
  public synchronized void hold(
      GroupPartition id,
      long epoch,
      byte[] keyHash,
      RawEvent event,
      String error,
      Duration firstRetry) {
    var partition = checkEpoch(id, epoch);
    if (!partition.events.containsKey(event.position())) {
      partition.holds.putIfAbsent(ByteBuffer.wrap(keyHash), firstRetry);
      store(partition, new HeldEvent(keyHash, event, 1, error));
    }
  }

  /** Records a held event as handled, and lifts the hold if it was the key's last one. */
  public synchronized void finish(GroupPartition id, long position) {
    var partition = partition(id);
    var key = ByteBuffer.wrap(partition.events.get(position).orElseThrow().keyHash());
    partition.events.put(position, Optional.empty());
    if (partition.events.values().stream()
        .flatMap(Optional::stream)
        .noneMatch(event -> ByteBuffer.wrap(event.keyHash()).equals(key))) {
      partition.holds.remove(key);
    }
  }

  /** The held event at a position, or empty if there is none. */
  public synchronized Optional<HeldEvent> heldEvent(GroupPartition id, long position) {
    return partition(id).events.getOrDefault(position, Optional.empty());
  }

  /** How long after it was created a hold is first due. */
  public synchronized Duration firstRetry(GroupPartition id, byte[] keyHash) {
    return partition(id).holds.get(ByteBuffer.wrap(keyHash));
  }

  private static void store(Partition partition, HeldEvent stored) {
    long position = stored.event().position();
    partition.events.headMap(position).values().removeIf(Optional::isEmpty);
    partition.events.put(position, Optional.of(stored));
  }

  private Partition checkEpoch(GroupPartition id, long epoch) {
    var partition = partition(id);
    if (partition.epoch != epoch) {
      throw new PartitionLostException(id);
    }
    return partition;
  }

  private Partition partition(GroupPartition id) {
    return partitions.computeIfAbsent(id, unused -> new Partition());
  }
}
