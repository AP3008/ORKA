package io.github.ap3008.orka.core.testing;

import static java.util.stream.Collectors.toSet;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.LeaseStore;
import io.github.ap3008.orka.core.internal.PartitionLostException;
import io.github.ap3008.orka.core.internal.RawEvent;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

/**
 * Both halves of the store, for tests. It outlives the owners and workers that use it, like a
 * database.
 */
public final class InMemoryHoldStore implements HoldStore, LeaseStore {

  private static final class Hold {
    final Duration firstRetry;

    /** Null if the key needs attention. */
    Instant nextAttempt;

    /** Null while no worker has claimed the key. */
    UUID token;

    Instant leaseUntil = Instant.MIN;

    Hold(Duration firstRetry, Instant nextAttempt) {
      this.firstRetry = firstRetry;
      this.nextAttempt = nextAttempt;
    }

    void giveUpLease(Instant nextAttempt) {
      this.nextAttempt = nextAttempt;
      token = null;
      leaseUntil = Instant.MIN;
    }
  }

  private static final class Partition {
    long epoch;

    /** By key hash. */
    final Map<ByteBuffer, Hold> holds = new HashMap<>();

    /** By position. A handled event is empty, because its contents are wiped. */
    final TreeMap<Long, Optional<HeldEvent>> events = new TreeMap<>();
  }

  private final Map<GroupPartition, Partition> partitions = new HashMap<>();
  private final InstantSource clock;

  public InMemoryHoldStore() {
    this(InstantSource.system());
  }

  public InMemoryHoldStore(InstantSource clock) {
    this.clock = clock;
  }

  @Override
  public synchronized Takeover takeOver(GroupPartition id, long savedProgress) {
    var partition = partition(id);
    partition.epoch++;
    return new Takeover(
        partition.epoch,
        partition.holds.keySet().stream().map(ByteBuffer::array).toList(),
        Set.copyOf(partition.events.tailMap(savedProgress).keySet()),
        heldEvents(partition));
  }

  @Override
  public synchronized Count count(GroupPartition id, long epoch, byte[] keyHash, RawEvent event) {
    var partition = checkEpoch(id, epoch);
    return new Count(
        heldEvents(partition),
        partition.holds.containsKey(ByteBuffer.wrap(keyHash))
            && !partition.events.containsKey(event.position()));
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
      partition.holds.putIfAbsent(
          ByteBuffer.wrap(keyHash), new Hold(firstRetry, after(firstRetry)));
      store(partition, new HeldEvent(keyHash, event, 1, error));
    }
  }

  @Override
  public synchronized Lease claim(String group, String topic, Duration length) {
    var now = clock.instant();
    record Due(GroupPartition id, ByteBuffer key, Hold hold) {}
    return partitions.entrySet().stream()
        .filter(entry -> entry.getKey().group().equals(group))
        .filter(entry -> entry.getKey().topic().equals(topic))
        .flatMap(entry ->
            entry.getValue().holds.entrySet().stream()
                .map(hold -> new Due(entry.getKey(), hold.getKey(), hold.getValue())))
        .filter(due -> due.hold().nextAttempt != null)
        .filter(due -> !due.hold().nextAttempt.isAfter(now))
        .filter(due -> !due.hold().leaseUntil.isAfter(now))
        .min(Comparator.comparing(due -> due.hold().nextAttempt))
        .map(due -> {
          due.hold().token = UUID.randomUUID();
          due.hold().leaseUntil = now.plus(length);
          var oldest = oldest(partition(due.id()), due.key()).orElseThrow();
          return new Lease(
              due.id(), due.key().array(), due.hold().token, oldest.event(), oldest.attempts());
        })
        .orElse(null);
  }

  @Override
  public synchronized void renew(Lease lease, Duration length) {
    holdOf(lease).ifPresent(hold -> hold.leaseUntil = clock.instant().plus(length));
  }

  @Override
  public synchronized Lease succeeded(Lease lease, Duration leaseForNext) {
    var hold = holdOf(lease).orElse(null);
    if (hold == null) {
      return null;
    }
    var partition = partition(lease.partition());
    partition.events.replace(lease.event().position(), Optional.empty());
    var next = liftOrNext(partition, ByteBuffer.wrap(lease.keyHash())).orElse(null);
    if (next == null) {
      return null;
    }
    if (leaseForNext == null) {
      hold.giveUpLease(clock.instant());
      return null;
    }
    hold.leaseUntil = clock.instant().plus(leaseForNext);
    return new Lease(
        lease.partition(), lease.keyHash(), lease.token(), next.event(), next.attempts());
  }

  @Override
  public synchronized void failed(Lease lease, String error, Duration delay) {
    holdOf(lease)
        .ifPresent(hold -> {
          partition(lease.partition())
              .events
              .computeIfPresent(
                  lease.event().position(),
                  (position, stored) ->
                      stored.map(held ->
                          new HeldEvent(held.keyHash(), held.event(), held.attempts() + 1, error)));
          hold.giveUpLease(after(delay));
        });
  }

  /** Records a held event as handled, and lifts the hold if it was the key's last one. */
  public synchronized void finish(GroupPartition id, long position) {
    var partition = partition(id);
    var key = ByteBuffer.wrap(partition.events.get(position).orElseThrow().keyHash());
    partition.events.put(position, Optional.empty());
    liftOrNext(partition, key);
  }

  /** Whether an event is stored at a position without its contents. */
  public synchronized boolean isWiped(GroupPartition id, long position) {
    return Optional.empty().equals(partition(id).events.get(position));
  }

  /** The held event at a position, or empty if there is none. */
  public synchronized Optional<HeldEvent> heldEvent(GroupPartition id, long position) {
    return partition(id).events.getOrDefault(position, Optional.empty());
  }

  /** Whether a key is on hold and needs attention. */
  public synchronized boolean needsAttention(GroupPartition id, byte[] keyHash) {
    var hold = partition(id).holds.get(ByteBuffer.wrap(keyHash));
    return hold != null && hold.nextAttempt == null;
  }

  /** How long after it was created a hold is first due, or null if it needed attention. */
  public synchronized Duration firstRetry(GroupPartition id, byte[] keyHash) {
    return partition(id).holds.get(ByteBuffer.wrap(keyHash)).firstRetry;
  }

  /** The hashes of all keys on hold. */
  public synchronized Set<ByteBuffer> holds(GroupPartition id) {
    return Set.copyOf(partition(id).holds.keySet());
  }

  public synchronized Set<ByteBuffer> holdsThatNeedAttention(GroupPartition id) {
    return partition(id).holds.entrySet().stream()
        .filter(hold -> hold.getValue().nextAttempt == null)
        .map(Map.Entry::getKey)
        .collect(toSet());
  }

  public synchronized List<HeldEvent> heldEvents(GroupPartition id) {
    return partition(id).events.values().stream().flatMap(Optional::stream).toList();
  }

  /** Ends a key's hold even if held events are left. Only for a broken version of the lift. */
  public synchronized void dropHold(GroupPartition id, byte[] keyHash) {
    partition(id).holds.remove(ByteBuffer.wrap(keyHash));
  }

  private Instant after(Duration delay) {
    return delay == null ? null : clock.instant().plus(delay);
  }

  /** The key's hold, or empty if the lease is lost. */
  private Optional<Hold> holdOf(Lease lease) {
    return Optional.ofNullable(
            partition(lease.partition()).holds.get(ByteBuffer.wrap(lease.keyHash())))
        .filter(hold -> lease.token().equals(hold.token));
  }

  /** The key's oldest held event. If there is none, lifts the hold. */
  private static Optional<HeldEvent> liftOrNext(Partition partition, ByteBuffer key) {
    var next = oldest(partition, key);
    if (next.isEmpty()) {
      partition.holds.remove(key);
    }
    return next;
  }

  private static Optional<HeldEvent> oldest(Partition partition, ByteBuffer key) {
    return partition.events.values().stream()
        .flatMap(Optional::stream)
        .filter(event -> ByteBuffer.wrap(event.keyHash()).equals(key))
        .findFirst();
  }

  private static int heldEvents(Partition partition) {
    return (int) partition.events.values().stream().filter(Optional::isPresent).count();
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
