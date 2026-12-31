package io.github.ap3008.orka.store.postgres.internal;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.LeaseStore;
import io.github.ap3008.orka.core.internal.OperatorStore;
import io.github.ap3008.orka.core.internal.PartitionLostException;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.core.internal.SkipRefusedException;
import io.github.ap3008.orka.core.internal.SkipRefusedException.Refusal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;

/**
 * Keeps holds in PostgreSQL, in the tables of {@link PostgresSchema}.
 *
 * <p>Every transaction locks rows in the order {@code partition_claim}, {@code held_key}, {@code
 * held_event}, because any other order can deadlock. A worker's transactions leave out the first
 * (ADR 0008), and so do an operator's. Each transaction runs on a connection of its own from the
 * {@link DataSource}, which must never hand out one that is bound to the caller's transaction.
 */
public final class PostgresHoldStore implements HoldStore, LeaseStore, OperatorStore {

  private static final String THIS_PARTITION =
      " where group_id = ? and topic = ? and partition = ?";
  private static final String THIS_KEY = THIS_PARTITION + " and key_hash = ?";

  /** The held events of the key in the row {@code held}. */
  private static final String OF_HELD =
      " where group_id = held.group_id and topic = held.topic and partition = held.partition"
          + " and key_hash = held.key_hash and state = 'HELD'";

  /** Counts from when it runs, not from the transaction's start, which may be a lock wait ago. */
  private static final String FROM_NOW = "clock_timestamp() + ? * interval '1 microsecond'";

  /** Few enough that the owner of their partition hardly waits, and no statement times out. */
  private static final int ROWS_PER_TRANSACTION = 500;

  /** Sees only changes whose commit was acknowledged. */
  public interface Observer {
    default void started(
        GroupPartition partition, long offset, String exceptionClass, boolean attention) {}

    default void failed(
        GroupPartition partition, long offset, String exceptionClass, boolean attention) {}

    default void succeeded(GroupPartition partition) {}

    default void lifted(GroupPartition partition, Duration duration) {}
  }

  private final Observer observer;
  private final DataSource dataSource;

  public PostgresHoldStore(DataSource dataSource) {
    this(dataSource, new Observer() {});
  }

  public PostgresHoldStore(DataSource dataSource, Observer observer) {
    this.observer = observer;
    this.dataSource = dataSource;
  }

  private void report(Consumer<Observer> change) {
    try {
      change.accept(observer);
    } catch (RuntimeException ignored) {
      return;
    }
  }

  private static String exceptionClass(String error) {
    int end = error.indexOf(':');
    return end < 0 ? error : error.substring(0, end);
  }

  @Override
  public long raiseEpoch(GroupPartition partition) {
    return inTransaction(transaction ->
        transaction
            .query(
                "insert into orka.partition_claim as claim (group_id, topic, partition, epoch)"
                    + " values (?, ?, ?, 1) on conflict (group_id, topic, partition)"
                    + " do update set epoch = claim.epoch + 1 returning epoch",
                row -> row.getLong(1),
                partition)
            .get(0));
  }

  /**
   * {@inheritDoc}
   *
   * <p>These must stay separate statements. Each one sees what was committed before it started. So
   * {@link #updateReplay} must be over before the first one that depends on a held event's state.
   */
  @Override
  public Takeover takeOver(GroupPartition partition, long epoch, long savedProgress) {
    return inTransaction(transaction -> {
      lockClaim(transaction, partition, epoch);
      var previousReplayUntil =
          transaction
              .query(
                  "select replay_until from orka.partition_claim" + THIS_PARTITION,
                  row -> Optional.ofNullable(row.getObject(1, Long.class)),
                  partition)
              .get(0);
      var replayUntil = updateReplay(transaction, partition, savedProgress);
      var heldKeys =
          transaction.query(
              "select key_hash from orka.held_key" + THIS_PARTITION,
              row -> row.getBytes(1),
              partition);
      var storedPositions =
          transaction.query(
              "select record_offset from orka.held_event"
                  + THIS_PARTITION
                  + " and record_offset >= ?",
              row -> row.getLong(1),
              partition,
              savedProgress);
      return new Takeover(
          heldKeys,
          Set.copyOf(storedPositions),
          heldEvents(transaction, partition),
          replayUntil.orElse(null),
          previousReplayUntil.orElse(null));
    });
  }

  /**
   * Starts a replay, goes on with one or ends it. Returns its end, or empty if there is none.
   *
   * <p>Workers don't lock {@code partition_claim} (ADR 0008), so one may be recording a success
   * right now. Locking the partition's keys waits for it, and only then can this see which events
   * are handled. The keys are locked in the order of {@link #retryNext}, or the two can deadlock.
   * The highest position is read before that, which is safe: only owners add or delete events.
   */
  private static Optional<Long> updateReplay(
      Transaction transaction, GroupPartition partition, long savedProgress) throws SQLException {
    var until =
        transaction
            .query(
                "update orka.partition_claim set replay_until = case"
                    + " when stored.highest > ? then stored.highest"
                    + " when replay_until >= ? then replay_until end"
                    + " from (select max(record_offset) highest from orka.held_event"
                    + THIS_PARTITION
                    + ") stored"
                    + THIS_PARTITION
                    + " returning replay_until",
                row -> Optional.ofNullable(row.getObject(1, Long.class)),
                savedProgress,
                savedProgress,
                partition,
                partition)
            .get(0);
    if (until.isPresent()) {
      transaction.query(
          "select 1 from orka.held_key" + THIS_PARTITION + " order by key_hash for update",
          row -> true,
          partition);
      transaction.update(
          "update orka.held_key set lease_token = null, lease_until = null" + THIS_PARTITION,
          partition);
      transaction.update(
          "delete from orka.held_event"
              + THIS_PARTITION
              + " and record_offset >= ? and state = 'DONE'",
          partition,
          savedProgress);
    }
    return until;
  }

  @Override
  public void endReplay(GroupPartition partition, long epoch) {
    inTransaction(transaction -> {
      lockClaim(transaction, partition, epoch);
      transaction.update(
          "update orka.partition_claim set replay_until = null" + THIS_PARTITION, partition);
      return true;
    });
  }

  @Override
  public Count count(GroupPartition partition, long epoch, byte[] keyHash, RawEvent event) {
    return inTransaction(transaction -> {
      lockClaim(transaction, partition, epoch);
      boolean onHold = lockHold(transaction, partition, keyHash);
      return new Count(
          heldEvents(transaction, partition), onHold && !isStored(transaction, partition, event));
    });
  }

  @Override
  public boolean append(GroupPartition partition, long epoch, byte[] keyHash, RawEvent event) {
    return inTransaction(transaction -> {
      lockClaim(transaction, partition, epoch);
      boolean onHold = lockHold(transaction, partition, keyHash);
      if (isStored(transaction, partition, event)) {
        return true;
      }
      if (onHold) {
        store(transaction, partition, keyHash, event, 0, null);
      }
      return onHold;
    });
  }

  @Override
  public void hold(
      GroupPartition partition,
      long epoch,
      byte[] keyHash,
      RawEvent event,
      String error,
      @Nullable Duration firstRetry) {
    boolean started =
        inTransaction(transaction -> {
          lockClaim(transaction, partition, epoch);
          boolean onHold = lockHold(transaction, partition, keyHash);
          if (isStored(transaction, partition, event)) {
            return false;
          }
          if (!onHold) {
            transaction.update(
                "insert into orka.held_key"
                    + " (group_id, topic, partition, key_hash, record_key, state, next_attempt_at)"
                    + " values (?, ?, ?, ?, ?, ?, now() + ? * interval '1 microsecond')",
                partition,
                keyHash,
                event.key(),
                firstRetry == null ? "NEEDS_ATTENTION" : "WAITING",
                micros(firstRetry == null ? Duration.ZERO : firstRetry));
          }
          store(transaction, partition, keyHash, event, 1, error);
          return !onHold;
        });
    if (started) {
      report(
          o -> o.started(partition, event.position(), exceptionClass(error), firstRetry == null));
    }
  }

  /**
   * Checks that the caller still owns the partition, and keeps it that way until the transaction
   * ends. A weaker lock would let the owner's next call run beside one that hasn't ended yet.
   */
  private static void lockClaim(Transaction transaction, GroupPartition partition, long epoch)
      throws SQLException {
    var current =
        transaction.query(
            "select epoch from orka.partition_claim" + THIS_PARTITION + " for update",
            row -> row.getLong(1),
            partition);
    if (!current.equals(List.of(epoch))) {
      throw new PartitionLostException(partition);
    }
  }

  private static boolean lockHold(Transaction transaction, GroupPartition partition, byte[] keyHash)
      throws SQLException {
    return transaction.exists(
        "select 1 from orka.held_key" + THIS_KEY + " for update", partition, keyHash);
  }

  private static int heldEvents(Transaction transaction, GroupPartition partition)
      throws SQLException {
    return transaction
        .query(
            "select count(*) from orka.held_event" + THIS_PARTITION + " and state = 'HELD'",
            row -> row.getInt(1),
            partition)
        .get(0);
  }

  private static boolean isStored(Transaction transaction, GroupPartition partition, RawEvent event)
      throws SQLException {
    return transaction.exists(
        "select 1 from orka.held_event" + THIS_PARTITION + " and record_offset = ?",
        partition,
        event.position());
  }

  private static void store(
      Transaction transaction,
      GroupPartition partition,
      byte[] keyHash,
      RawEvent event,
      int attempts,
      @Nullable String error)
      throws SQLException {
    transaction.update(
        "insert into orka.held_event"
            + " (group_id, topic, partition, record_offset, key_hash, record_key, record_value,"
            + " record_headers, record_timestamp, record_timestamp_type, record_leader_epoch,"
            + " state, attempts, last_error, held_at)"
            + " values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'HELD', ?, ?, now())",
        partition,
        event.position(),
        keyHash,
        event.key(),
        event.value(),
        HeaderBytes.of(event.headers()),
        event.timestamp(),
        event.timestampType(),
        event.leaderEpoch(),
        attempts,
        error);
    transaction.update(
        "delete from orka.held_event"
            + THIS_PARTITION
            + " and record_offset < ? and state = 'DONE'",
        partition,
        event.position());
  }

  @SuppressWarnings("ArrayRecordComponent")
  private record Key(GroupPartition partition, byte[] hash) {}

  @Override
  public @Nullable Lease claim(String group, String topic, Duration length) {
    return inTransaction(
            transaction -> Optional.ofNullable(claim(transaction, group, topic, length)))
        .orElse(null);
  }

  /**
   * These must stay separate statements. The first one can lock a key just after another worker
   * finished an event of it, or just after a replay of its partition started, and only a statement
   * that starts later is sure to see that. After such a replay, the next search leaves the
   * partition out.
   */
  private static @Nullable Lease claim(
      Transaction transaction, String group, String topic, Duration length) throws SQLException {
    Key key;
    do {
      var due =
          transaction.query(
              "select partition, key_hash from orka.held_key"
                  + " where group_id = ? and topic = ? and state = 'WAITING'"
                  + " and next_attempt_at <= now()"
                  + " and (lease_until is null or lease_until <= now())"
                  + " and partition not in (select partition from orka.partition_claim"
                  + " where group_id = ? and topic = ? and replay_until is not null)"
                  + " order by next_attempt_at limit 1 for update skip locked",
              row -> new Key(new GroupPartition(group, topic, row.getInt(1)), row.getBytes(2)),
              group,
              topic,
              group,
              topic);
      if (due.isEmpty()) {
        return null;
      }
      key = due.get(0);
    } while (isReplaying(transaction, key.partition()));
    var token = UUID.randomUUID();
    transaction.update(
        "update orka.held_key set lease_token = ?, lease_until = " + FROM_NOW + THIS_KEY,
        token,
        micros(length),
        key.partition(),
        key.hash());
    var oldest = oldestHeld(transaction, key.partition(), key.hash()).get(0);
    return new Lease(key.partition(), key.hash(), token, oldest.event(), oldest.attempts());
  }

  private static boolean isReplaying(Transaction transaction, GroupPartition partition)
      throws SQLException {
    return transaction.exists(
        "select 1 from orka.partition_claim" + THIS_PARTITION + " and replay_until is not null",
        partition);
  }

  @Override
  public void renew(Lease lease, Duration length) {
    inTransaction(transaction -> {
      boolean current = lockLease(transaction, lease);
      if (current) {
        extend(transaction, lease, length);
      }
      return current;
    });
  }

  @Override
  public @Nullable Lease succeeded(Lease lease, @Nullable Duration leaseForNext) {
    var result = inTransaction(transaction -> succeeded(transaction, lease, leaseForNext));
    if (result.recorded()) {
      report(o -> o.succeeded(lease.partition()));
    }
    result.duration().ifPresent(duration -> report(o -> o.lifted(lease.partition(), duration)));
    return result.next();
  }

  private record Success(boolean recorded, @Nullable Lease next, Optional<Duration> duration) {}

  private static Optional<Duration> lift(
      Transaction transaction, GroupPartition partition, byte[] keyHash) throws SQLException {
    return transaction
        .query(
            "delete from orka.held_key"
                + THIS_KEY
                + " returning greatest(0, extract(epoch from clock_timestamp() - started_at) * 1000000)::bigint",
            row -> Duration.of(row.getLong(1), ChronoUnit.MICROS),
            partition,
            keyHash)
        .stream()
        .findFirst();
  }

  private static Success succeeded(
      Transaction transaction, Lease lease, @Nullable Duration leaseForNext) throws SQLException {
    var partition = lease.partition();
    if (!lockLease(transaction, lease)) {
      return new Success(false, null, Optional.empty());
    }
    boolean recorded =
        transaction.update(
                "update orka.held_event set state = 'DONE', finished_at = now(), key_hash = null,"
                    + " record_key = null, record_value = null, record_headers = null,"
                    + " record_timestamp = null, record_timestamp_type = null,"
                    + " record_leader_epoch = null, last_error = null"
                    + THIS_PARTITION
                    + " and record_offset = ? and state = 'HELD'",
                partition,
                lease.event().position())
            == 1;
    var oldest = oldestHeld(transaction, partition, lease.keyHash());
    if (oldest.isEmpty()) {
      return new Success(recorded, null, lift(transaction, partition, lease.keyHash()));
    }
    if (leaseForNext == null) {
      giveUp(transaction, lease, Duration.ZERO);
      return new Success(recorded, null, Optional.empty());
    }
    extend(transaction, lease, leaseForNext);
    var next = oldest.get(0);
    return new Success(
        recorded,
        new Lease(partition, lease.keyHash(), lease.token(), next.event(), next.attempts()),
        Optional.empty());
  }

  @Override
  public void failed(Lease lease, String error, @Nullable Duration delay) {
    boolean recorded =
        inTransaction(transaction -> {
          if (!lockLease(transaction, lease)) {
            return false;
          }
          int updated =
              transaction.update(
                  "update orka.held_event set attempts = attempts + 1, last_error = ?"
                      + THIS_PARTITION
                      + " and record_offset = ? and state = 'HELD'",
                  error,
                  lease.partition(),
                  lease.event().position());
          if (delay == null) {
            transaction.update(
                "update orka.held_key set lease_token = null, lease_until = null,"
                    + " state = 'NEEDS_ATTENTION'"
                    + THIS_KEY,
                lease.partition(),
                lease.keyHash());
          } else {
            giveUp(transaction, lease, delay);
          }
          return updated == 1;
        });
    if (recorded) {
      report(o ->
          o.failed(
              lease.partition(), lease.event().position(), exceptionClass(error), delay == null));
    }
  }

  /** Locks the key's hold, unless the lease is lost. */
  private static boolean lockLease(Transaction transaction, Lease lease) throws SQLException {
    return transaction.exists(
        "select 1 from orka.held_key" + THIS_KEY + " and lease_token = ? for update",
        lease.partition(),
        lease.keyHash(),
        lease.token());
  }

  private static void extend(Transaction transaction, Lease lease, Duration length)
      throws SQLException {
    transaction.update(
        "update orka.held_key set lease_until = " + FROM_NOW + THIS_KEY,
        micros(length),
        lease.partition(),
        lease.keyHash());
  }

  private static void giveUp(Transaction transaction, Lease lease, Duration delay)
      throws SQLException {
    transaction.update(
        "update orka.held_key set lease_token = null, lease_until = null, next_attempt_at = "
            + FROM_NOW
            + THIS_KEY,
        micros(delay),
        lease.partition(),
        lease.keyHash());
  }

  private record Oldest(RawEvent event, int attempts) {}

  private static List<Oldest> oldestHeld(
      Transaction transaction, GroupPartition partition, byte[] keyHash) throws SQLException {
    return transaction.query(
        "select record_offset, record_timestamp, record_timestamp_type, record_leader_epoch,"
            + " record_key, record_value, record_headers, attempts"
            + " from orka.held_event"
            + THIS_KEY
            + " and state = 'HELD' order by record_offset limit 1",
        row ->
            new Oldest(
                new RawEvent(
                    row.getLong(1),
                    row.getLong(2),
                    row.getString(3),
                    row.getObject(4, Integer.class),
                    row.getBytes(5),
                    row.getBytes(6),
                    HeaderBytes.read(row.getBytes(7))),
                row.getInt(8)),
        partition,
        keyHash);
  }

  @Override
  public List<HeldKey> list(
      String group, String topic, boolean onlyNeedsAttention, @Nullable HeldKey after, int limit) {
    int partition = after == null ? -1 : after.partition().partition();
    return inTransaction(transaction ->
        transaction.query(
            "select held.partition, held.key_hash, held.record_key, held.state,"
                + " (select count(*) from orka.held_event"
                + OF_HELD
                + "), oldest.record_offset, oldest.held_at, oldest.attempts, held.next_attempt_at,"
                + " oldest.last_error, coalesce(held.lease_until > now(), false)"
                + " from orka.held_key held cross join lateral"
                + " (select record_offset, held_at, attempts, last_error from orka.held_event"
                + OF_HELD
                + " order by record_offset limit 1) oldest"
                + " where held.group_id = ? and held.topic = ?"
                + " and (held.partition, held.key_hash) > (?, ?)"
                + " and (held.state = 'NEEDS_ATTENTION' or not ?)"
                + " order by held.partition, held.key_hash limit ?",
            row -> {
              var state = State.valueOf(row.getString(4));
              return new HeldKey(
                  new GroupPartition(group, topic, row.getInt(1)),
                  row.getBytes(2),
                  row.getBytes(3),
                  state,
                  row.getLong(5),
                  row.getLong(6),
                  instant(row, 7),
                  row.getInt(8),
                  state == State.NEEDS_ATTENTION ? null : instant(row, 9),
                  row.getString(10),
                  row.getBoolean(11));
            },
            new GroupPartition(group, topic, partition),
            after == null ? new byte[0] : after.keyHash(),
            onlyNeedsAttention,
            limit));
  }

  /**
   * One group and topic. Waiting and attention count keys, events counts held events, seconds is
   * the oldest event's age and fullest is the largest partition count.
   */
  public record Held(
      String group,
      String topic,
      long waiting,
      long attention,
      long events,
      double seconds,
      long fullest) {}

  /** Reads all groups and topics with holds in one snapshot, without locking their keys. */
  public List<Held> held() {
    return inTransaction(transaction ->
        transaction.query(
            """
            with keys as (
              select group_id, topic, count(*) filter (where state = 'WAITING') waiting,
                     count(*) filter (where state = 'NEEDS_ATTENTION') attention
              from orka.held_key group by group_id, topic
            ), partitions as (
              select group_id, topic, partition, count(*) events, min(held_at) oldest
              from orka.held_event where state = 'HELD' group by group_id, topic, partition
            )
            select group_id, topic, waiting, attention, sum(events),
                   greatest(0, extract(epoch from now() - min(oldest))), max(events)
            from partitions join keys using (group_id, topic)
            group by group_id, topic, waiting, attention
            """,
            row ->
                new Held(
                    row.getString(1),
                    row.getString(2),
                    row.getLong(3),
                    row.getLong(4),
                    row.getLong(5),
                    row.getDouble(6),
                    row.getLong(7))));
  }

  @Override
  public List<HoldCount> countHolds() {
    return inTransaction(transaction ->
        transaction.query(
            "select group_id, topic, count(*) from orka.held_key group by group_id, topic",
            row -> new HoldCount(row.getString(1), row.getString(2), row.getLong(3))));
  }

  private static Instant instant(ResultSet row, int column) throws SQLException {
    return row.getObject(column, OffsetDateTime.class).toInstant();
  }

  @Override
  public Retry retry(GroupPartition partition, byte[] keyHash) {
    return inTransaction(transaction -> {
      var running = lockAndSeeIfRunning(transaction, partition, keyHash);
      if (running.isEmpty()) {
        return Retry.NOT_ON_HOLD;
      }
      if (running.get(0)) {
        return Retry.RUNNING;
      }
      makeDue(
          transaction, partition.group(), partition.topic(), List.of(new Key(partition, keyHash)));
      return Retry.DUE;
    });
  }

  /** Locks the key's hold. Returns whether it has a live lease, or nothing if there is no hold. */
  private static List<Boolean> lockAndSeeIfRunning(
      Transaction transaction, GroupPartition partition, byte[] keyHash) throws SQLException {
    return transaction.query(
        "select coalesce(lease_until > now(), false) from orka.held_key" + THIS_KEY + " for update",
        row -> row.getBoolean(1),
        partition,
        keyHash);
  }

  @Override
  public int retryAll(String group, String topic) {
    int retried = 0;
    var last = new Key(new GroupPartition(group, topic, -1), new byte[0]);
    while (true) {
      var after = last;
      var keys = inTransaction(transaction -> retryNext(transaction, after));
      if (keys.isEmpty()) {
        return retried;
      }
      retried += keys.size();
      last = keys.get(keys.size() - 1);
    }
  }

  /**
   * Retries the next keys after one, and locks them in the order of the list. Without a fixed
   * order, two of these at once can deadlock.
   */
  private static List<Key> retryNext(Transaction transaction, Key after) throws SQLException {
    var group = after.partition().group();
    var topic = after.partition().topic();
    var keys =
        transaction.query(
            "select partition, key_hash from orka.held_key"
                + " where group_id = ? and topic = ? and (partition, key_hash) > (?, ?)"
                + " and (lease_until is null or lease_until <= now())"
                + " order by partition, key_hash limit ? for update",
            row -> new Key(new GroupPartition(group, topic, row.getInt(1)), row.getBytes(2)),
            after.partition(),
            after.hash(),
            ROWS_PER_TRANSACTION);
    makeDue(transaction, group, topic, keys);
    return keys;
  }

  /**
   * Needs the keys to be locked by an earlier statement, for the same reason as {@link
   * #claim(Transaction, String, String, Duration)}.
   *
   * <p>The oldest events are found before they are joined. Without statistics, for example soon
   * after the tables were created, PostgreSQL would otherwise compare every key with every event of
   * its partition, and time out.
   */
  private static void makeDue(Transaction transaction, String group, String topic, List<Key> keys)
      throws SQLException {
    int[] partitions = keys.stream().mapToInt(key -> key.partition().partition()).toArray();
    byte[][] hashes = keys.stream().map(Key::hash).toArray(byte[][]::new);
    transaction.update(
        "update orka.held_key held set state = 'WAITING', lease_token = null, lease_until = null,"
            + " next_attempt_at ="
            + " case held.state when 'WAITING' then least(held.next_attempt_at, now()) else now()"
            + " end from unnest(?::int[], ?::bytea[]) as due (partition, key_hash)"
            + " where held.group_id = ? and held.topic = ?"
            + " and held.partition = due.partition and held.key_hash = due.key_hash",
        partitions,
        hashes,
        group,
        topic);
    transaction.update(
        "with oldest as materialized (select due.partition, first.record_offset"
            + " from unnest(?::int[], ?::bytea[]) as due (partition, key_hash)"
            + " cross join lateral (select record_offset from orka.held_event"
            + " where group_id = ? and topic = ? and partition = due.partition"
            + " and key_hash = due.key_hash and state = 'HELD'"
            + " order by record_offset limit 1) first)"
            + " update orka.held_event event set attempts = 0 from oldest"
            + " where event.group_id = ? and event.topic = ?"
            + " and event.partition = oldest.partition"
            + " and event.record_offset = oldest.record_offset",
        partitions,
        hashes,
        group,
        topic,
        group,
        topic);
  }

  /**
   * {@inheritDoc}
   *
   * <p>These must stay separate statements, for the same reason as in {@link #claim(Transaction,
   * String, String, Duration)}: while this waits for the key's lock, a replay can start, a worker
   * can finish the event, and the owner can store another one.
   */
  @Override
  public void skip(
      GroupPartition partition, byte[] keyHash, long position, String operator, String reason) {
    if (operator.isBlank()) {
      throw new SkipRefusedException(Refusal.BLANK_OPERATOR);
    }
    if (reason.isBlank()) {
      throw new SkipRefusedException(Refusal.BLANK_REASON);
    }
    Optional<Duration> duration =
        inTransaction(transaction -> {
          var running = lockAndSeeIfRunning(transaction, partition, keyHash);
          if (running.isEmpty()) {
            throw new SkipRefusedException(Refusal.NOT_ON_HOLD);
          }
          if (running.get(0)) {
            throw new SkipRefusedException(Refusal.RUNNING);
          }
          if (isReplaying(transaction, partition)) {
            throw new SkipRefusedException(Refusal.REPLAYING);
          }
          if (oldestHeld(transaction, partition, keyHash).get(0).event().position() != position) {
            throw new SkipRefusedException(Refusal.NOT_OLDEST);
          }
          transaction.update(
              "update orka.held_event set state = 'SKIPPED', finished_at = clock_timestamp(),"
                  + " skipped_by = ?, skip_reason = ?"
                  + THIS_PARTITION
                  + " and record_offset = ?",
              operator,
              reason,
              partition,
              position);
          if (oldestHeld(transaction, partition, keyHash).isEmpty()) {
            return lift(transaction, partition, keyHash);
          } else {
            makeDue(
                transaction,
                partition.group(),
                partition.topic(),
                List.of(new Key(partition, keyHash)));
          }
          return Optional.empty();
        });
    duration.ifPresent(elapsed -> report(o -> o.lifted(partition, elapsed)));
  }

  @Override
  public void wipeSkipped(Duration retention) {
    if (retention.isNegative() || retention.isZero()) {
      throw new IllegalArgumentException("The retention must be above 0, but is " + retention);
    }
    int wiped;
    do {
      wiped = inTransaction(transaction -> wipeNextSkipped(transaction, retention));
    } while (wiped == ROWS_PER_TRANSACTION);
  }

  /**
   * The index {@code held_event_skipped} has only the events that aren't wiped yet. Its condition
   * must be repeated here, or PostgreSQL reads the whole table. The rows are found again by their
   * place, because without statistics a join could read the whole table too.
   */
  private static int wipeNextSkipped(Transaction transaction, Duration retention)
      throws SQLException {
    return transaction
        .query(
            "update orka.held_event set key_hash = null, record_key = null, record_value = null,"
                + " record_headers = null, record_timestamp = null, record_timestamp_type = null,"
                + " record_leader_epoch = null, last_error = null"
                + " where ctid = any (array(select ctid from orka.held_event"
                + " where state = 'SKIPPED' and key_hash is not null"
                + " and finished_at <= now() - ? * interval '1 microsecond'"
                + " order by finished_at limit ? for update skip locked)) returning 1",
            row -> true,
            micros(retention),
            ROWS_PER_TRANSACTION)
        .size();
  }

  private static long micros(Duration duration) {
    return duration.dividedBy(ChronoUnit.MICROS.getDuration());
  }

  /**
   * Runs one transaction and hands the connection back as it was. The isolation level and the
   * timeouts are set for this transaction only, so the pool's next user never sees them. The server
   * normally answers first, even on a lock timeout. A silent server can't enforce its own limits,
   * so the driver gives up a second later.
   */
  private <T> T inTransaction(Work<T> work) {
    Connection connection;
    try {
      connection = dataSource.getConnection();
    } catch (SQLException e) {
      throw new IllegalStateException("Could not connect to PostgreSQL", e);
    }
    try (connection;
        var ignored = limitSilentReads(connection)) {
      boolean autoCommit = connection.getAutoCommit();
      connection.setAutoCommit(false);
      T result;
      try {
        try (var settings = connection.createStatement()) {
          settings.execute("set transaction isolation level read committed");
          settings.execute("set local statement_timeout = '5s'");
          settings.execute("set local idle_in_transaction_session_timeout = '5s'");
        }
        result = work.run(new Transaction(connection));
        connection.commit();
      } catch (Throwable failure) {
        rollBack(connection, autoCommit, failure);
        throw failure;
      }
      connection.setAutoCommit(autoCommit);
      return result;
    } catch (SQLException e) {
      throw withoutRowContents(e);
    }
  }

  private interface RestoreTimeout extends AutoCloseable {
    @Override
    void close() throws SQLException;
  }

  private static RestoreTimeout limitSilentReads(Connection connection) throws SQLException {
    int original = connection.getNetworkTimeout();
    if (original > 0 && original <= 6000) {
      return () -> {};
    }
    connection.setNetworkTimeout(Runnable::run, 6000);
    return () -> connection.setNetworkTimeout(Runnable::run, original);
  }

  /** Auto-commit is only restored after a rollback that worked, because restoring it commits. */
  private static void rollBack(Connection connection, boolean autoCommit, Throwable failure) {
    try {
      connection.rollback();
      connection.setAutoCommit(autoCommit);
    } catch (SQLException e) {
      failure.addSuppressed(e);
    }
  }

  /**
   * PostgreSQL's messages can quote the row that failed, and this exception will be logged. So it
   * only keeps the error code and the place.
   */
  private static IllegalStateException withoutRowContents(SQLException e) {
    var failure = new IllegalStateException("PostgreSQL failed with SQLSTATE " + e.getSQLState());
    failure.setStackTrace(e.getStackTrace());
    return failure;
  }

  @FunctionalInterface
  private interface Work<T> {
    T run(Transaction transaction) throws SQLException;
  }

  @FunctionalInterface
  private interface Row<T> {
    T read(ResultSet row) throws SQLException;
  }

  /** Runs statements. A partition as a parameter stands for its group, topic and number. */
  private record Transaction(Connection connection) {

    <T> List<T> query(String sql, Row<T> row, @Nullable Object... parameters) throws SQLException {
      try (var statement = connection.prepareStatement(sql)) {
        bind(statement, parameters);
        var result = new ArrayList<T>();
        try (var rows = statement.executeQuery()) {
          while (rows.next()) {
            result.add(row.read(rows));
          }
        }
        return result;
      }
    }

    boolean exists(String sql, Object... parameters) throws SQLException {
      return !query(sql, row -> true, parameters).isEmpty();
    }

    int update(String sql, @Nullable Object... parameters) throws SQLException {
      try (var statement = connection.prepareStatement(sql)) {
        bind(statement, parameters);
        return statement.executeUpdate();
      }
    }

    private static void bind(PreparedStatement statement, @Nullable Object... parameters)
        throws SQLException {
      int i = 1;
      for (var parameter : parameters) {
        if (parameter instanceof GroupPartition partition) {
          statement.setString(i++, partition.group());
          statement.setString(i++, partition.topic());
          statement.setInt(i++, partition.partition());
        } else {
          statement.setObject(i++, parameter);
        }
      }
    }
  }
}
