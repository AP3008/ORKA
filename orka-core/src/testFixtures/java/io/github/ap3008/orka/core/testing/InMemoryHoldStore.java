package io.github.ap3008.orka.core.testing;

import static java.util.stream.Collectors.toSet;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.LeaseStore;
import io.github.ap3008.orka.core.internal.OperatorStore;
import io.github.ap3008.orka.core.internal.PartitionLostException;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.core.internal.SkipRefusedException;
import io.github.ap3008.orka.core.internal.SkipRefusedException.Refusal;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Stream;

/**
 * All three roles of the store, for tests. It outlives the owners and workers that use it, like a
 * database.
 */
public final class InMemoryHoldStore implements HoldStore, LeaseStore, OperatorStore {

  private static final Comparator<HeldKey> BY_PARTITION_AND_HASH =
      Comparator.comparingInt((HeldKey key) -> key.partition().partition())
          .thenComparing(HeldKey::keyHash, Arrays::compareUnsigned);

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

    /** Null if the partition is not replaying. */
    Long replayUntil;

    /** By key hash. */
    final Map<ByteBuffer, Hold> holds = new HashMap<>();

    /** By position. A handled or skipped event is empty. */
    final TreeMap<Long, Optional<HeldEvent>> events = new TreeMap<>();

    /** Those of the empty events that were skipped instead of handled, by position. */
    final Map<Long, SkippedEvent> skipped = new HashMap<>();

    void deleteHandled(Map<Long, Optional<HeldEvent>> from) {
      from.entrySet()
          .removeIf(event -> event.getValue().isEmpty() && !skipped.containsKey(event.getKey()));
    }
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
  public synchronized long raiseEpoch(GroupPartition id) {
    return ++partition(id).epoch;
  }

  @Override
  public synchronized Takeover takeOver(GroupPartition id, long epoch, long savedProgress) {
    var partition = checkEpoch(id, epoch);
    var previousReplayUntil = partition.replayUntil;
    if (!partition.events.isEmpty() && partition.events.lastKey() > savedProgress) {
      partition.replayUntil = partition.events.lastKey();
    } else if (partition.replayUntil != null && partition.replayUntil < savedProgress) {
      partition.replayUntil = null;
    }
    if (partition.replayUntil != null) {
      partition.holds.values().forEach(hold -> hold.giveUpLease(hold.nextAttempt));
      partition.deleteHandled(partition.events.tailMap(savedProgress));
    }
    return new Takeover(
        partition.holds.keySet().stream().map(ByteBuffer::array).toList(),
        Set.copyOf(partition.events.tailMap(savedProgress).keySet()),
        heldEvents(partition),
        partition.replayUntil,
        previousReplayUntil);
  }

  @Override
  public synchronized void endReplay(GroupPartition id, long epoch) {
    checkEpoch(id, epoch).replayUntil = null;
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
    store(partition, new HeldEvent(keyHash, event, 0, null, clock.instant()));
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
      var now = clock.instant();
      partition.holds.putIfAbsent(
          ByteBuffer.wrap(keyHash), new Hold(firstRetry, after(now, firstRetry)));
      store(partition, new HeldEvent(keyHash, event, 1, error, now));
    }
  }

  @Override
  public synchronized Lease claim(String group, String topic, Duration length) {
    var now = clock.instant();
    return holdsOf(group, topic)
        .filter(due -> partition(due.id()).replayUntil == null)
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
                      stored.map(held -> withAttempts(held, held.attempts() + 1, error)));
          hold.giveUpLease(after(clock.instant(), delay));
        });
  }

  @Override
  public synchronized List<HeldKey> list(
      String group, String topic, boolean onlyNeedsAttention, HeldKey after, int limit) {
    var now = clock.instant();
    return holdsOf(group, topic)
        .map(held -> heldKey(held, now))
        .filter(key -> !onlyNeedsAttention || key.state() == State.NEEDS_ATTENTION)
        .sorted(BY_PARTITION_AND_HASH)
        .filter(key -> after == null || BY_PARTITION_AND_HASH.compare(key, after) > 0)
        .limit(limit)
        .toList();
  }

  private HeldKey heldKey(FiledHold held, Instant now) {
    var partition = partition(held.id());
    var oldest = oldest(partition, held.key()).orElseThrow();
    return new HeldKey(
        held.id(),
        held.key().array(),
        oldest.event().key(),
        held.hold().nextAttempt == null ? State.NEEDS_ATTENTION : State.WAITING,
        heldEvents(partition, held.key()).count(),
        oldest.event().position(),
        oldest.heldAt(),
        oldest.attempts(),
        held.hold().nextAttempt,
        oldest.error(),
        held.hold().leaseUntil.isAfter(now));
  }

  @Override
  public synchronized List<HoldCount> countHolds() {
    var keys = new HashMap<List<String>, Long>();
    partitions.forEach((id, partition) -> {
      if (!partition.holds.isEmpty()) {
        keys.merge(List.of(id.group(), id.topic()), (long) partition.holds.size(), Long::sum);
      }
    });
    return keys.entrySet().stream()
        .map(entry -> new HoldCount(entry.getKey().get(0), entry.getKey().get(1), entry.getValue()))
        .toList();
  }

  @Override
  public synchronized Retry retry(GroupPartition id, byte[] keyHash) {
    var partition = partition(id);
    var key = ByteBuffer.wrap(keyHash);
    var hold = partition.holds.get(key);
    if (hold == null) {
      return Retry.NOT_ON_HOLD;
    }
    var now = clock.instant();
    if (hold.leaseUntil.isAfter(now)) {
      return Retry.RUNNING;
    }
    boolean alreadyDue = hold.nextAttempt != null && hold.nextAttempt.isBefore(now);
    hold.giveUpLease(alreadyDue ? hold.nextAttempt : now);
    var oldest = oldest(partition, key).orElseThrow();
    partition.events.put(
        oldest.event().position(), Optional.of(withAttempts(oldest, 0, oldest.error())));
    return Retry.DUE;
  }

  @Override
  public synchronized int retryAll(String group, String topic) {
    return (int)
        holdsOf(group, topic)
            .filter(held -> retry(held.id(), held.key().array()) == Retry.DUE)
            .count();
  }

  @Override
  public synchronized void skip(
      GroupPartition id, byte[] keyHash, long position, String operator, String reason) {
    if (operator.isBlank()) {
      throw new SkipRefusedException(Refusal.BLANK_OPERATOR);
    }
    if (reason.isBlank()) {
      throw new SkipRefusedException(Refusal.BLANK_REASON);
    }
    var partition = partition(id);
    var key = ByteBuffer.wrap(keyHash);
    var hold = partition.holds.get(key);
    if (hold == null) {
      throw new SkipRefusedException(Refusal.NOT_ON_HOLD);
    }
    var now = clock.instant();
    if (hold.leaseUntil.isAfter(now)) {
      throw new SkipRefusedException(Refusal.RUNNING);
    }
    if (partition.replayUntil != null) {
      throw new SkipRefusedException(Refusal.REPLAYING);
    }
    var oldest = oldest(partition, key).orElseThrow();
    if (oldest.event().position() != position) {
      throw new SkipRefusedException(Refusal.NOT_OLDEST);
    }
    partition.events.put(position, Optional.empty());
    partition.skipped.put(position, new SkippedEvent(oldest, operator, reason, now));
    if (liftOrNext(partition, key).isPresent()) {
      retry(id, keyHash);
    }
  }

  @Override
  public synchronized void wipeSkipped(Duration retention) {
    if (retention.isNegative() || retention.isZero()) {
      throw new IllegalArgumentException("The retention must be above 0, but is " + retention);
    }
    var latest = clock.instant().minus(retention);
    for (var partition : partitions.values()) {
      partition.skipped.replaceAll((position, event) ->
          event.skippedAt().isAfter(latest)
              ? event
              : new SkippedEvent(null, event.operator(), event.reason(), event.skippedAt()));
    }
  }

  /** Records a held event as handled, and lifts the hold if it was the key's last one. */
  public synchronized void finish(GroupPartition id, long position) {
    var partition = partition(id);
    var key = ByteBuffer.wrap(partition.events.get(position).orElseThrow().keyHash());
    partition.events.put(position, Optional.empty());
    liftOrNext(partition, key);
  }

  /** The skipped event at a position, or empty if there is none. */
  public synchronized Optional<SkippedEvent> skippedEvent(GroupPartition id, long position) {
    return Optional.ofNullable(partition(id).skipped.get(position));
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

  private static Instant after(Instant now, Duration delay) {
    return delay == null ? null : now.plus(delay);
  }

  private static HeldEvent withAttempts(HeldEvent held, int attempts, String error) {
    return new HeldEvent(held.keyHash(), held.event(), attempts, error, held.heldAt());
  }

  private record FiledHold(GroupPartition id, ByteBuffer key, Hold hold) {}

  private Stream<FiledHold> holdsOf(String group, String topic) {
    return partitions.entrySet().stream()
        .filter(entry -> entry.getKey().group().equals(group))
        .filter(entry -> entry.getKey().topic().equals(topic))
        .flatMap(entry ->
            entry.getValue().holds.entrySet().stream()
                .map(hold -> new FiledHold(entry.getKey(), hold.getKey(), hold.getValue())));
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
    return heldEvents(partition, key).findFirst();
  }

  private static Stream<HeldEvent> heldEvents(Partition partition, ByteBuffer key) {
    return partition.events.values().stream()
        .flatMap(Optional::stream)
        .filter(event -> ByteBuffer.wrap(event.keyHash()).equals(key));
  }

  private static int heldEvents(Partition partition) {
    return (int) partition.events.values().stream().filter(Optional::isPresent).count();
  }

  private static void store(Partition partition, HeldEvent stored) {
    long position = stored.event().position();
    partition.deleteHandled(partition.events.headMap(position));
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
