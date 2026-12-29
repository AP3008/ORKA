package io.github.ap3008.orka.store.postgres.internal;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.HoldStore.Takeover;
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
import java.util.function.Function;
import java.util.function.UnaryOperator;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Pauses the owner's {@code hold} right before it commits and runs a second call meanwhile. The
 * broken versions change the store's SQL on its way to PostgreSQL, so the published code needs no
 * switch.
 */
@Timeout(60)
class StoreRaceTest {

  private static final GroupPartition PARTITION = new GroupPartition("payments", "transfers", 0);
  private static final byte[] SAM = {1};
  private static final RawEvent EVENT = new RawEvent(1, 0, SAM, SAM, List.of());
  private static final UnaryOperator<String> REAL = UnaryOperator.identity();
  private static final UnaryOperator<String> CLAIM_NOT_LOCKED = claimLock("");
  private static final UnaryOperator<String> CLAIM_LOCKED_FOR_SHARE = claimLock(" for share");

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
  void g5WithForShareTheHoldAppearsAfterTheOwnerWasToldThereIsNone() throws Exception {
    var stored =
        duringAHold(CLAIM_LOCKED_FOR_SHARE, store -> store.append(PARTITION, epoch, SAM, EVENT));

    assertFalse(stored.waited());
    assertFalse(stored.result());
    assertTrue(TestDatabase.heldEvent(database, PARTITION, 1).isPresent());
  }

  @Test
  void g5OwnerThatStopsInsideItsHoldLosesItAndThePartition() throws Exception {
    var holding = holdAndPause(REAL);

    var takeover = takeOverWithin(Duration.ofSeconds(10));
    resume.countDown();

    assertEquals(List.of(), takeover.heldKeys());
    var failure = assertThrows(ExecutionException.class, holding::get);
    assertInstanceOf(IllegalStateException.class, failure.getCause());
    assertTrue(TestDatabase.heldEvent(database, PARTITION, 1).isEmpty());
  }

  private <T> SecondCall<T> duringAHold(UnaryOperator<String> sql, Function<HoldStore, T> call)
      throws Exception {
    var second = new Interceptor();
    second.sql = sql;

    var holding = holdAndPause(sql);
    var calling = threads.submit(() -> call.apply(new PostgresHoldStore(second.over(database))));
    boolean waited = waitsForALock(calling);
    resume.countDown();
    holding.get();
    return new SecondCall<>(calling.get(), waited);
  }

  /** Starts a hold and returns once it is about to commit. */
  private Future<?> holdAndPause(UnaryOperator<String> sql) throws InterruptedException {
    var owner = new Interceptor();
    owner.sql = sql;
    owner.beforeCommit = this::pause;
    var holding =
        threads.submit(() ->
            new PostgresHoldStore(owner.over(database))
                .hold(PARTITION, epoch, SAM, EVENT, "", Duration.ofSeconds(1)));
    paused.await();
    return holding;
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

  private static UnaryOperator<String> claimLock(String lock) {
    return sql -> sql.contains("orka.partition_claim") ? sql.replace(" for update", lock) : sql;
  }
}
