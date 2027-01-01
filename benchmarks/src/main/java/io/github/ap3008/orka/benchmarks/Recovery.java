package io.github.ap3008.orka.benchmarks;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import javax.sql.DataSource;

/**
 * B4: lets customers fail until enough events are held, and then measures how long it takes until
 * the last hold is lifted.
 *
 * <p>The recovery starts at the moment the handler works again. It ends when the database has no
 * hold left, which is a little later than the last successful run. Both are found by looking at the
 * database again and again, so the end is known only as precisely as the looks are apart.
 */
final class Recovery {

  /**
   * @param target how many held events ended the failure
   * @param heldAtStart how many were really held then
   * @param joinedLater events that were held after that, behind the older ones of their customer
   * @param failureMillis how long the failure lasted, which decides how far the retries are apart
   * @param longestWaitMillis how long after the start the last of the held customers was due for
   *     its next attempt
   * @param recoveryMillis null if a hold was left when the runner gave up. At most {@code
   *     precisionMillis} too long.
   * @param trafficEndedFirst whether the recovery went on after the last event was sent
   */
  record Summary(
      int target,
      long heldAtStart,
      int customersAtStart,
      long joinedLater,
      long failureMillis,
      long longestWaitMillis,
      Long recoveryMillis,
      Long precisionMillis,
      boolean trafficEndedFirst) {}

  /**
   * @param count how many customers are on hold
   * @param longestWaitMillis how long it is until the last of them is due
   */
  record Keys(int count, long longestWaitMillis) {}

  /** What the database has now. */
  interface Holds {
    long events();

    Keys keys();
  }

  private final int target;
  private final Instant failureStart;
  private final Instant trafficEnd;
  private final InstantSource clock;
  private final Holds holds;
  private final Runnable endFailure;
  private Instant start;
  private long heldAtStart;
  private Keys keysAtStart;
  private Instant lastSeenHeld;
  private Instant cleared;

  Recovery(
      int target,
      Instant failureStart,
      Instant trafficEnd,
      InstantSource clock,
      Holds holds,
      Runnable endFailure) {
    this.target = target;
    this.failureStart = failureStart;
    this.trafficEnd = trafficEnd;
    this.clock = clock;
    this.holds = holds;
    this.endFailure = endFailure;
  }

  /** Looks at the database once. */
  synchronized void look() {
    if (cleared != null) {
      return;
    }
    if (start == null) {
      heldAtStart = holds.events();
      if (heldAtStart >= target) {
        endFailure.run();
        start = clock.instant();
        lastSeenHeld = start;
        keysAtStart = holds.keys();
      }
      return;
    }
    var asked = clock.instant();
    if (holds.keys().count() == 0) {
      cleared = clock.instant();
    } else {
      lastSeenHeld = asked;
    }
  }

  synchronized boolean started() {
    return start != null;
  }

  synchronized boolean cleared() {
    return cleared != null;
  }

  /**
   * Null if the target wasn't reached.
   *
   * @param held how many events were held at any time of the run
   */
  synchronized Summary summary(long held) {
    if (start == null) {
      return null;
    }
    return new Summary(
        target,
        heldAtStart,
        keysAtStart.count(),
        held - heldAtStart,
        Duration.between(failureStart, start).toMillis(),
        keysAtStart.longestWaitMillis(),
        cleared == null ? null : Duration.between(start, cleared).toMillis(),
        cleared == null ? null : Duration.between(lastSeenHeld, cleared).toMillis(),
        cleared == null || cleared.isAfter(trafficEnd));
  }

  static Holds in(DataSource database) {
    return new Holds() {
      @Override
      public long events() {
        return read("select count(*), 0 from orka.held_event where state = 'HELD'").count();
      }

      @Override
      public Keys keys() {
        return read(
            "select count(*), coalesce(greatest(0, 1000 * extract(epoch from"
                + " max(next_attempt_at) - clock_timestamp())), 0)::bigint from orka.held_key");
      }

      private Keys read(String query) {
        try (var connection = database.getConnection();
            var statement = connection.createStatement();
            var row = statement.executeQuery(query)) {
          row.next();
          return new Keys(row.getInt(1), row.getLong(2));
        } catch (SQLException failure) {
          throw new IllegalStateException("Could not read the holds.", failure);
        }
      }
    };
  }
}
