package io.github.ap3008.orka.store.postgres.internal;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.HoldStore.Takeover;
import io.github.ap3008.orka.core.internal.LeaseStore.Lease;
import io.github.ap3008.orka.core.internal.OperatorStore.HeldKey;
import io.github.ap3008.orka.core.internal.OperatorStore.Retry;
import io.github.ap3008.orka.core.internal.RawEvent;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Pauses one call right before it commits and runs a second one meanwhile. The broken versions
 * change the store's SQL on its way to PostgreSQL, so the published code needs no switch.
 */
@Timeout(60)
class StoreRaceTest {

  private static final GroupPartition PARTITION = new GroupPartition("payments", "transfers", 0);
  private static final byte[] SAM = {1};
  private static final RawEvent EVENT = new RawEvent(1, 0, SAM, SAM, List.of());
  private static final RawEvent NEXT_EVENT = new RawEvent(2, 0, SAM, SAM, List.of());
  private static final Duration LEASE = Duration.ofSeconds(30);
  private static final UnaryOperator<String> REAL = UnaryOperator.identity();
  private static final UnaryOperator<String> CLAIM_NOT_LOCKED = lock("orka.partition_claim", "");
  private static final UnaryOperator<String> CLAIM_LOCKED_FOR_SHARE =
      lock("orka.partition_claim", " for share");

  private static final UnaryOperator<String> HOLD_NOT_LOCKED = lock("orka.held_key", "");

  private static DataSource database;

  private final ExecutorService threads = Executors.newFixedThreadPool(2);
  private final CountDownLatch paused = new CountDownLatch(1);
  private final CountDownLatch resume = new CountDownLatch(1);
  private long epoch;

  /** The result of the second call, and whether PostgreSQL made it wait for the first. */
  private record SecondCall<T>(T result, boolean waited) {}

  /** The app's database may have a stricter default isolation level than the store needs. */
  @BeforeAll
  static void createTables() throws SQLException {
    database = TestDatabase.create("races");
    PostgresSchema.migrate(database);
    TestDatabase.execute(
        database, "alter database races set default_transaction_isolation = 'repeatable read'");
  }

  @BeforeEach
  void takeOver() throws SQLException {
    TestDatabase.empty(database);
    epoch = new PostgresHoldStore(database).takeOver(PARTITION, 0).epoch();
  }

  @AfterEach
  void stop() {
    resume.countDown();
    threads.shutdownNow();
  }

  @Test
  void g5NewOwnerSeesTheHoldThatTheOldOneIsStoring() throws Exception {
    var takeover = duringAHold(REAL, store -> store.takeOver(PARTITION, 0));

    assertTrue(takeover.waited());
    assertArrayEquals(SAM, takeover.result().heldKeys().get(0));
    assertEquals(Set.of(1L), takeover.result().storedPositions());
    assertEquals(1, takeover.result().heldEvents());
  }

  @Test
  void g5WithoutTheClaimLockTheNewOwnerMissesTheHold() throws Exception {
    SecondCall<Takeover> takeover =
        duringAHold(CLAIM_NOT_LOCKED, store -> store.takeOver(PARTITION, 0));

    assertFalse(takeover.waited());
    assertEquals(List.of(), takeover.result().heldKeys());
    assertEquals(Set.of(), takeover.result().storedPositions());
    assertTrue(TestDatabase.heldEvent(database, PARTITION, 1).isPresent());
  }

  @Test
  void g5EventOfferedAgainWaitsForItsHoldThatCommitsLate() throws Exception {
    var stored = duringAHold(REAL, store -> store.append(PARTITION, epoch, SAM, EVENT));

    assertTrue(stored.waited());
    assertTrue(stored.result());
  }

  @Test
  void g1CountWaitsForAHoldThatCommitsLate() throws Exception {
    var count = duringAHold(REAL, store -> store.count(PARTITION, epoch, SAM, EVENT));

    assertTrue(count.waited());
    assertEquals(new HoldStore.Count(1, false), count.result());
  }

  @Test
  void g5WithForShareTheHoldAppearsAfterTheOwnerWasToldThereIsNone() throws Exception {
    var stored =
        duringAHold(CLAIM_LOCKED_FOR_SHARE, store -> store.append(PARTITION, epoch, SAM, EVENT));

    assertFalse(stored.waited());
    assertFalse(stored.result());
    assertTrue(TestDatabase.heldEvent(database, PARTITION, 1).isPresent());
  }

  @Test
  void g5OwnerThatStopsInsideItsHoldLosesItAndThePartition() throws Exception {
    var holding = startAndPause(this::hold, REAL);

    var takeover = takeOverWithin(Duration.ofSeconds(10));
    resume.countDown();

    assertEquals(List.of(), takeover.heldKeys());
    var failure = assertThrows(ExecutionException.class, holding::get);
    assertInstanceOf(IllegalStateException.class, failure.getCause());
    assertTrue(TestDatabase.heldEvent(database, PARTITION, 1).isEmpty());
  }

  @Test
  void g4EventThatArrivesWhileTheHoldIsLiftedIsRunByTheOwner() throws Exception {
    var stored = appendDuringALift(REAL);

    assertTrue(stored.waited());
    assertFalse(stored.result());
    assertFalse(isStranded());
  }

  @Test
  void g4WithoutTheHoldLockTheEventIsStranded() throws Exception {
    var stored = appendDuringALift(HOLD_NOT_LOCKED);

    assertFalse(stored.waited());
    assertTrue(stored.result());
    assertTrue(isStranded());
  }

  @Test
  void g4HoldThatIsStoredWhileTheOldOneIsLiftedIsANewOne() throws Exception {
    var lease = holdAndClaim(LEASE);

    var stored =
        during(
            store -> store.succeeded(lease, LEASE),
            REAL,
            store -> {
              store.hold(PARTITION, epoch, SAM, NEXT_EVENT, "", Duration.ZERO);
              return true;
            });

    assertTrue(stored.waited());
    assertFalse(isStranded());
    var next = new PostgresHoldStore(database).claim("payments", "transfers", LEASE);
    assertEquals(2, next.event().position());
  }

  @Test
  void g5NewOwnerKnowsTheEventWhoseSuccessIsBeingRecorded() throws Exception {
    var lease = holdAndClaim(LEASE);

    var takeover =
        during(store -> store.succeeded(lease, LEASE), REAL, store -> store.takeOver(PARTITION, 1));

    assertFalse(takeover.waited());
    assertEquals(Set.of(1L), takeover.result().storedPositions());
    long newEpoch = takeover.result().epoch();
    assertFalse(new PostgresHoldStore(database).append(PARTITION, newEpoch, SAM, NEXT_EVENT));
    assertFalse(isStranded());
  }

  @Test
  void g4HoldIsNotLiftedWhileTheOwnerStoresAnEvent() throws Exception {
    var lease = holdAndClaim(LEASE);

    var next =
        during(
            store -> store.append(PARTITION, epoch, SAM, NEXT_EVENT),
            REAL,
            store -> store.succeeded(lease, LEASE));

    assertTrue(next.waited());
    assertEquals(2, next.result().event().position());
    assertFalse(isStranded());
  }

  @Test
  void g5RepeatedSuccessWaitsForTheFirstOneThatCommitsLate() throws Exception {
    var lease = holdAndClaim(LEASE);
    new PostgresHoldStore(database).append(PARTITION, epoch, SAM, NEXT_EVENT);

    var next =
        during(
            store -> store.succeeded(lease, LEASE), REAL, store -> store.succeeded(lease, LEASE));

    assertTrue(next.waited());
    assertEquals(2, next.result().event().position());
    assertTrue(TestDatabase.heldEvent(database, PARTITION, 2).isPresent());
  }

  /**
   * Both calls take a lock that ends with their transaction. So the claim's first statement has
   * started, and sees event 1 as held, but locks the key only after event 1 is finished.
   */
  @Test
  void g5ClaimDoesNotReturnAnEventThatWasFinishedWhileItLockedTheKey() throws Exception {
    UnaryOperator<String> oneAtATime =
        sql ->
            sql.contains(" for update")
                ? sql.replace("where", "where (select pg_advisory_xact_lock(1)) is not null and")
                : sql;
    var expired = holdAndClaim(Duration.ZERO);
    new PostgresHoldStore(database).append(PARTITION, epoch, SAM, NEXT_EVENT);

    var claimed =
        during(
            store -> store.succeeded(expired, null),
            oneAtATime,
            store -> store.claim("payments", "transfers", LEASE));

    assertTrue(claimed.waited());
    assertEquals(2, claimed.result().event().position());
  }

  @Test
  void g3ClaimPassesOverAKeyThatTheOwnerHasLocked() throws Exception {
    byte[] priya = {2};
    var store = new PostgresHoldStore(database);
    store.hold(PARTITION, epoch, SAM, EVENT, "", Duration.ZERO);
    var priyasEvent = new RawEvent(3, 0, priya, priya, List.of());
    store.hold(PARTITION, epoch, priya, priyasEvent, "", Duration.ZERO);

    var claimed =
        during(
            owner -> owner.append(PARTITION, epoch, SAM, NEXT_EVENT),
            REAL,
            worker -> worker.claim("payments", "transfers", LEASE));

    assertFalse(claimed.waited());
    assertEquals(3, claimed.result().event().position());
  }

  @Test
  void g2RetryDoesNotTakeTheLeaseThatAWorkerIsJustGetting() throws Exception {
    var retried = retryDuringAClaim(REAL);

    assertTrue(retried.waited());
    assertEquals(Retry.RUNNING, retried.result());
    assertTrue(onlyKey().running());
    assertEquals(1, onlyKey().attempts());
  }

  @Test
  void g2WithoutTheHoldLockRetryTakesTheLeaseAway() throws Exception {
    var retried =
        retryDuringAClaim(sql -> sql.contains("skip locked") ? sql : HOLD_NOT_LOCKED.apply(sql));

    assertEquals(Retry.DUE, retried.result());
    assertFalse(onlyKey().running());
  }

  @Test
  void g2RetryAllPassesOverTheKeyThatAWorkerIsJustClaiming() throws Exception {
    hold(Duration.ZERO);

    var retried =
        during(
            store -> store.claim("payments", "transfers", LEASE),
            REAL,
            store -> store.retryAll("payments", "transfers"));

    assertTrue(retried.waited());
    assertEquals(0, retried.result());
    assertTrue(onlyKey().running());
  }

  @Test
  void g1FailureThatArrivesDuringARetryCannotUndoIt() throws Exception {
    var expired = holdAndClaim(Duration.ZERO);

    var failed =
        during(
            store -> store.retry(PARTITION, SAM),
            REAL,
            store -> {
              store.failed(expired, "late", null);
              return true;
            });

    assertTrue(failed.waited());
    assertIsDueWithNoAttempts();
  }

  @Test
  void g1RetryThatWaitsForALateFailureStillMakesTheKeyDue() throws Exception {
    var expired = holdAndClaim(Duration.ZERO);

    var retried =
        during(
            store -> store.failed(expired, "late", null),
            REAL,
            store -> store.retry(PARTITION, SAM));

    assertTrue(retried.waited());
    assertEquals(Retry.DUE, retried.result());
    assertIsDueWithNoAttempts();
  }

  @Test
  void g1RetryThatWaitsForASuccessResetsTheNextEvent() throws Exception {
    var expired = holdAndClaim(Duration.ZERO);
    new PostgresHoldStore(database).hold(PARTITION, epoch, SAM, NEXT_EVENT, "", Duration.ZERO);

    var retried =
        during(store -> store.succeeded(expired, null), REAL, store -> store.retry(PARTITION, SAM));

    assertTrue(retried.waited());
    assertEquals(Retry.DUE, retried.result());
    assertEquals(2, onlyKey().oldestPosition());
    assertIsDueWithNoAttempts();
  }

  @Test
  void g1TwoRetriesOfAllKeysWaitForEachOther() throws Exception {
    byte[] priya = {2};
    var store = new PostgresHoldStore(database);
    hold(Duration.ofHours(1));
    store.hold(PARTITION, epoch, priya, NEXT_EVENT, "", null);

    var second =
        during(
            first -> first.retryAll("payments", "transfers"),
            REAL,
            other -> other.retryAll("payments", "transfers"));

    assertTrue(second.waited());
    assertEquals(2, second.result());
  }

  @Test
  void g3ListAndTheOwnerDoNotWaitForEachOther() throws Exception {
    hold(Duration.ZERO);

    var listed =
        during(
            store -> store.append(PARTITION, epoch, SAM, NEXT_EVENT),
            REAL,
            store -> store.list("payments", "transfers", false, null, 10));

    assertFalse(listed.waited());
    assertEquals(1, listed.result().get(0).heldEvents());
  }

  @Test
  void g3ListMakesNoOwnerOrWorkerWait() throws Exception {
    hold(Duration.ZERO);

    var lease =
        during(
            store -> store.list("payments", "transfers", false, null, 10),
            REAL,
            store -> {
              store.append(PARTITION, epoch, SAM, NEXT_EVENT);
              return store.claim("payments", "transfers", LEASE);
            });

    assertFalse(lease.waited());
    assertEquals(1, lease.result().event().position());
  }

  private SecondCall<Retry> retryDuringAClaim(UnaryOperator<String> sql) throws Exception {
    hold(Duration.ZERO);
    return during(
        store -> store.claim("payments", "transfers", LEASE),
        sql,
        store -> store.retry(PARTITION, SAM));
  }

  private void hold(Duration firstRetry) {
    new PostgresHoldStore(database).hold(PARTITION, epoch, SAM, EVENT, "", firstRetry);
  }

  private static HeldKey onlyKey() {
    var keys = new PostgresHoldStore(database).list("payments", "transfers", false, null, 10);
    assertEquals(1, keys.size());
    return keys.get(0);
  }

  private static void assertIsDueWithNoAttempts() {
    var lease = new PostgresHoldStore(database).claim("payments", "transfers", LEASE);
    assertNotNull(lease);
    assertEquals(0, lease.attempts());
  }

  private SecondCall<Boolean> appendDuringALift(UnaryOperator<String> sql) throws Exception {
    var lease = holdAndClaim(LEASE);
    return during(
        store -> store.succeeded(lease, LEASE),
        sql,
        store -> store.append(PARTITION, epoch, SAM, NEXT_EVENT));
  }

  private Lease holdAndClaim(Duration length) {
    var store = new PostgresHoldStore(database);
    store.hold(PARTITION, epoch, SAM, EVENT, "", Duration.ZERO);
    return store.claim("payments", "transfers", length);
  }

  /** Whether an event is held that no worker will ever reach. */
  private static boolean isStranded() throws SQLException {
    try (var connection = database.getConnection();
        var statement = connection.createStatement();
        var rows =
            statement.executeQuery(
                "select from orka.held_event where state = 'HELD'"
                    + " and (group_id, topic, partition, key_hash)"
                    + " not in (select group_id, topic, partition, key_hash from orka.held_key)")) {
      return rows.next();
    }
  }

  private <T> SecondCall<T> duringAHold(UnaryOperator<String> sql, Function<HoldStore, T> call)
      throws Exception {
    return during(this::hold, sql, call::apply);
  }

  private void hold(HoldStore store) {
    store.hold(PARTITION, epoch, SAM, EVENT, "", Duration.ofSeconds(1));
  }

  /** Pauses the first call right before it commits, and runs the second one meanwhile. */
  private <T> SecondCall<T> during(
      Consumer<PostgresHoldStore> firstCall,
      UnaryOperator<String> sql,
      Function<PostgresHoldStore, T> secondCall)
      throws Exception {
    var second = new Interceptor();
    second.sql = sql;

    var pausing = startAndPause(firstCall, sql);
    var calling =
        threads.submit(() -> secondCall.apply(new PostgresHoldStore(second.over(database))));
    boolean waited = waitsForALock(calling);
    resume.countDown();
    pausing.get();
    return new SecondCall<>(calling.get(), waited);
  }

  /** Starts a call and returns once it is about to commit. */
  private Future<?> startAndPause(Consumer<PostgresHoldStore> call, UnaryOperator<String> sql)
      throws InterruptedException {
    var first = new Interceptor();
    first.sql = sql;
    first.beforeCommit = this::pause;
    var pausing = threads.submit(() -> call.accept(new PostgresHoldStore(first.over(database))));
    paused.await();
    return pausing;
  }

  /** Tries again like an owner does, because its own wait for the lock can time out first. */
  private static Takeover takeOverWithin(Duration limit) {
    long start = System.nanoTime();
    while (true) {
      try {
        return new PostgresHoldStore(database).takeOver(PARTITION, 0);
      } catch (IllegalStateException e) {
        if (System.nanoTime() - start > limit.toNanos()) {
          throw e;
        }
      }
    }
  }

  private void pause() {
    paused.countDown();
    try {
      resume.await();
    } catch (InterruptedException e) {
      throw new AssertionError(e);
    }
  }

  /** Returns true once PostgreSQL reports a blocked session, or false if the call ends first. */
  private static boolean waitsForALock(Future<?> call) throws Exception {
    try (var connection = database.getConnection();
        var blocked =
            connection.prepareStatement(
                "select from pg_stat_activity where datname = 'races'"
                    + " and cardinality(pg_blocking_pids(pid)) > 0")) {
      while (true) {
        try (var rows = blocked.executeQuery()) {
          if (rows.next()) {
            return true;
          }
        }
        if (call.isDone()) {
          return false;
        }
      }
    }
  }

  private static UnaryOperator<String> lock(String table, String lock) {
    return sql -> sql.contains(table) ? sql.replace(" for update", lock) : sql;
  }
}
