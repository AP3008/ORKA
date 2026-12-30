package io.github.ap3008.orka.store.postgres.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.PartitionOwner;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.core.internal.RetrySettings;
import io.github.ap3008.orka.core.internal.Timing;
import io.github.ap3008.orka.core.internal.Worker;
import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The real worker on the real store, with a pool of one connection. */
@Timeout(60)
class PostgresWorkerTest {

  private static final GroupPartition PARTITION = new GroupPartition("payments", "transfers", 0);
  private static final byte[] SAM = {1};

  /** Renews once, at the start of a round. No test here makes the store fail. */
  private static final Timing TIMING =
      new Timing() {
        @Override
        public Runnable every(Duration interval, Runnable action) {
          action.run();
          return () -> {};
        }

        @Override
        public void sleep(Duration duration) {
          throw new AssertionError("The store failed");
        }
      };

  private static DataSource database;

  private final AtomicBoolean inUse = new AtomicBoolean();
  private final Interceptor sql = new Interceptor();
  private final DataSource pool = sql.over(poolOfOne());
  private final PostgresHoldStore store = new PostgresHoldStore(pool);
  private final List<Long> ran = new ArrayList<>();
  private Connection connection;

  @BeforeAll
  static void createTables() throws SQLException {
    database = TestDatabase.create("workers");
    PostgresSchema.migrate(database);
  }

  @BeforeEach
  void connect() throws SQLException {
    TestDatabase.empty(database);
    connection = database.getConnection();
  }

  @AfterEach
  void close() throws SQLException {
    connection.close();
  }

  @Test
  void g2NoConnectionIsInUseWhileTheHandlerRuns() throws Exception {
    long epoch = holdTwoEvents();
    var worker =
        worker(event -> {
          try (var free = pool.getConnection()) {
            ran.add(event.position());
          }
        });

    assertTrue(worker.round());

    assertEquals(List.of(1L, 2L), ran);
    assertFalse(store.append(PARTITION, epoch, SAM, event(3)));
  }

  /**
   * PostgreSQL's clock is moved instead of the instance's, which a test can't move. Only the
   * difference between them matters.
   */
  @ParameterizedTest
  @ValueSource(strings = {"+", "-"})
  void g5InstanceClockThatIsOneHourWrongChangesNothing(String direction) throws Exception {
    sql.sql =
        statement ->
            statement.replaceAll(
                "(now|clock_timestamp)\\(\\)", "($1() " + direction + " interval '1 hour')");
    long epoch = holdTwoEvents();
    var claimedByAnother = new ArrayList<Boolean>();
    var another = worker(event -> {});
    var worker =
        worker(event -> {
          ran.add(event.position());
          claimedByAnother.add(another.round());
          if (ran.size() == 1) {
            throw new IOException("down");
          }
        });

    long start = System.nanoTime();
    assertTrue(worker.round());
    while (!worker.round()) {
      assertTrue(since(start).toSeconds() < 30, "The key is never due again");
    }
    var waited = since(start);

    assertEquals(List.of(1L, 1L, 2L), ran);
    assertEquals(List.of(false, false, false), claimedByAnother);
    assertTrue(waited.toMillis() >= 700, waited::toString);
    assertFalse(store.append(PARTITION, epoch, SAM, event(3)));
  }

  static List<String> messages() {
    return List.of("\0a".repeat(2_500), "\ud83d\ude00".repeat(2_500), "\ude00 broken \ud83d");
  }

  @ParameterizedTest(name = "{index}")
  @MethodSource("messages")
  void g1FailureWithAnyMessageIsStoredByTheOwnerAndByAWorker(String message) throws Exception {
    var failure = new IOException(message);
    var atOnce = new RetrySettings(Duration.ofNanos(1), Duration.ofNanos(1), 100, 10_000);
    var owner =
        PartitionOwner.takeOver(store, PARTITION, () -> 0, saved -> {}, atOnce, (full, held) -> {});

    owner.arrived(
        event(1),
        () -> {
          throw failure;
        });

    var held = TestDatabase.heldEvent(database, PARTITION, 1).orElseThrow();
    assertEquals(1, held.attempts());
    assertTrue(held.error().startsWith("java.io.IOException: "), held::error);
    assertTrue(
        worker(
                event -> {
                  throw failure;
                })
            .round());
    var again = TestDatabase.heldEvent(database, PARTITION, 1).orElseThrow();
    assertEquals(2, again.attempts());
    assertEquals(held.error(), again.error());
  }

  private static Duration since(long start) {
    return Duration.ofNanos(System.nanoTime() - start);
  }

  private interface Handler {
    void handle(RawEvent event) throws Exception;
  }

  private Worker worker(Handler handler) {
    return new Worker(
        store,
        "payments",
        "transfers",
        (partition, event) -> handler.handle(event),
        TIMING,
        new RetrySettings(Duration.ofSeconds(1), Duration.ofSeconds(1), 100, 10_000));
  }

  private long holdTwoEvents() {
    long epoch = store.raiseEpoch(PARTITION);
    store.hold(PARTITION, epoch, SAM, event(1), "", Duration.ZERO);
    assertTrue(store.append(PARTITION, epoch, SAM, event(2)));
    return epoch;
  }

  private static RawEvent event(long position) {
    return new RawEvent(position, 0, "CreateTime", null, SAM, SAM, List.of());
  }

  /** Refuses a second connection at once, where a real pool would wait. */
  private DataSource poolOfOne() {
    return Interceptor.proxy(
        DataSource.class,
        (proxy, method, arguments) -> {
          if (inUse.getAndSet(true)) {
            throw new SQLException("The only connection is in use");
          }
          return Interceptor.proxy(
              Connection.class,
              (closeable, call, parameters) -> {
                if (call.getName().equals("close")) {
                  inUse.set(false);
                  return null;
                }
                return call.invoke(connection, parameters);
              });
        });
  }
}
