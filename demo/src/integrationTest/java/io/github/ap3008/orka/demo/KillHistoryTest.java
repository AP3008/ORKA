package io.github.ap3008.orka.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.ap3008.orka.core.testing.OrderChecker.Event;
import io.github.ap3008.orka.demo.KillHistory.Claim;
import io.github.ap3008.orka.demo.KillHistory.LoggedRun;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Sam's deposit and withdrawal, judged by hand-written histories. Needs no container. */
class KillHistoryTest {

  private static final Event DEPOSIT = new Event("sam", 1);
  private static final Event WITHDRAWAL = new Event("sam", 2);

  private final List<LoggedRun> runs = new ArrayList<>();
  private final List<Claim> claims = new ArrayList<>(List.of(new Claim(0, null, "app-1", at(0))));

  @Test
  void runsInOrderAreClean() {
    owner("app-1", DEPOSIT, 1, 2);
    owner("app-1", WITHDRAWAL, 3, 4);

    assertSummary("2 events sent, 0 lost, 0 out of order, 0 repeats, 0 excluded, 0 cut short");
  }

  /** G1. */
  @Test
  void g1CountsAnEventThatNeverSucceededAsLost() {
    owner("app-1", DEPOSIT, 1, 2);

    assertSummary("2 events sent, 1 lost, 1 out of order, 0 repeats, 0 excluded, 0 cut short");
  }

  /** G2. */
  @Test
  void g2CountsAnOvertakenEventAsOutOfOrder() {
    owner("app-1", WITHDRAWAL, 1, 2);
    owner("app-1", DEPOSIT, 3, 4);

    assertSummary("2 events sent, 0 lost, 2 out of order, 0 repeats, 0 excluded, 0 cut short");
  }

  /** G5. */
  @Test
  void g5CountsRepeatsInOrder() {
    owner("app-1", DEPOSIT, 1, 2);
    claims.add(new Claim(0, null, "app-2", at(3)));
    owner("app-2", DEPOSIT, 4, 5);
    owner("app-2", WITHDRAWAL, 6, 7);

    assertSummary("2 events sent, 0 lost, 0 out of order, 1 repeats, 0 excluded, 0 cut short");
  }

  /** G1. A run that a kill cut short proves nothing about its event. */
  @Test
  void g1CutShortRunIsNoSuccess() {
    owner("app-1", DEPOSIT, 1, 2);
    cutShort("app-1", WITHDRAWAL, 3, 4);

    assertSummary("2 events sent, 1 lost, 1 out of order, 0 repeats, 0 excluded, 1 cut short");
  }

  /** G2. The old owner's late run is excluded only because another app had claimed by then. */
  @Test
  void g2ExcludesARunThatFinishedAfterAnotherOwnersClaim() {
    claims.add(new Claim(0, null, "app-2", at(3)));
    owner("app-2", DEPOSIT, 4, 5);
    owner("app-2", WITHDRAWAL, 6, 7);
    owner("app-1", DEPOSIT, 2, 8);

    assertSummary("2 events sent, 0 lost, 0 out of order, 0 repeats, 1 excluded, 0 cut short");
  }

  /** G2. Nobody saw when a run that was cut short ended, so its early start still counts. */
  @Test
  void g2NeverExcludesARunThatWasCutShort() {
    cutShort("app-1", WITHDRAWAL, 1, 8);
    claims.add(new Claim(0, null, "app-2", at(3)));
    owner("app-2", DEPOSIT, 4, 5);
    owner("app-2", WITHDRAWAL, 6, 7);

    assertSummary("2 events sent, 0 lost, 1 out of order, 0 repeats, 0 excluded, 1 cut short");
  }

  /** G2. The same runs count if the partition was never claimed by another app. */
  @Test
  void g2KeepsARunThatOnlyLooksWrong() {
    owner("app-1", DEPOSIT, 4, 5);
    owner("app-1", WITHDRAWAL, 6, 7);
    owner("app-1", DEPOSIT, 2, 8);

    assertSummary("2 events sent, 0 lost, 1 out of order, 1 repeats, 0 excluded, 0 cut short");
  }

  /** G4. A worker needs the key's lease and not the partition. */
  @Test
  void g4JudgesAWorkerByItsLease() {
    claims.add(new Claim(0, "sam", "app-2", at(1)));
    worker("app-2", DEPOSIT, 2, 3);
    worker("app-2", WITHDRAWAL, 4, 5);
    claims.add(new Claim(0, "sam", "app-1", at(6)));
    worker("app-2", WITHDRAWAL, 5, 7);

    assertSummary("2 events sent, 0 lost, 0 out of order, 0 repeats, 1 excluded, 0 cut short");
  }

  /** Retry topics have no claims, so none of their runs may be left out. */
  @Test
  void withoutClaimsEveryRunCounts() {
    owner("app-2", DEPOSIT, 4, 5);
    owner("app-2", WITHDRAWAL, 6, 7);
    owner("app-1", DEPOSIT, 2, 8);

    assertEquals(
        "2 events sent, 0 lost, 1 out of order, 1 repeats, 0 excluded, 0 cut short",
        KillHistory.judgeWithoutClaims(List.of(DEPOSIT, WITHDRAWAL), runs).toString());
  }

  @Test
  void aRunWithoutAnyClaimIsAnError() {
    worker("app-1", DEPOSIT, 1, 2);

    assertThrows(IllegalStateException.class, this::history);
  }

  private void owner(String app, Event event, int start, int finish) {
    add(event, app, false, start, finish, true);
  }

  private void worker(String app, Event event, int start, int finish) {
    add(event, app, true, start, finish, true);
  }

  private void cutShort(String app, Event event, int start, int death) {
    add(event, app, false, start, death, false);
  }

  private void add(
      Event event, String app, boolean worker, int start, int finish, boolean finished) {
    runs.add(
        new LoggedRun(
            event,
            "payments",
            0,
            app,
            worker,
            at(start),
            at(finish),
            finished ? at(finish) : null,
            finished,
            finished));
  }

  private KillHistory history() {
    return KillHistory.judge(List.of(DEPOSIT, WITHDRAWAL), runs, claims);
  }

  private void assertSummary(String expected) {
    assertEquals(expected, history().toString());
  }

  private static Instant at(int second) {
    return Instant.ofEpochSecond(second);
  }
}
