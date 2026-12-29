package io.github.ap3008.orka.core.testing;

import static io.github.ap3008.orka.core.testing.OrderChecker.Guarantee.G1_NO_LOSS;
import static io.github.ap3008.orka.core.testing.OrderChecker.Guarantee.G2_ORDER_PER_KEY;
import static io.github.ap3008.orka.core.testing.OrderChecker.Guarantee.G5_REPEATS_IN_ORDER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.ap3008.orka.core.testing.OrderChecker.Event;
import io.github.ap3008.orka.core.testing.OrderChecker.Guarantee;
import io.github.ap3008.orka.core.testing.OrderChecker.Report;
import io.github.ap3008.orka.core.testing.OrderChecker.Run;
import io.github.ap3008.orka.core.testing.OrderChecker.Violation;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class OrderCheckerTest {

  private static final List<Event> THREE = List.of(sam(1), sam(2), sam(3));

  @Test
  void cleanRunHasNoViolations() {
    assertEquals(new Report(List.of(), 0, 0), check(THREE, successes(1, 2, 3)));
  }

  @Test
  void cleanReplayInOrderOnlyCountsRepeats() {
    assertEquals(new Report(List.of(), 2, 0), check(THREE, successes(1, 2, 3, 2, 3)));
  }

  @Test
  void lostEventBreaksG1() {
    assertViolations(
        check(THREE, successes(1, 2)),
        violation(G1_NO_LOSS, 3),
        violation(G5_REPEATS_IN_ORDER, 2, 3));
  }

  @Test
  void withdrawalBeforeFailedDepositSucceedsBreaksG2() {
    var history = List.of(failure(1, 0, 1), success(2, 2, 3), success(1, 4, 5));

    assertViolations(
        check(List.of(sam(1), sam(2)), history),
        violation(G2_ORDER_PER_KEY, 2, 1),
        violation(G5_REPEATS_IN_ORDER, 1, 2));
  }

  @Test
  void firstRunCountsForG2EvenIfItFailed() {
    var history = List.of(failure(1, 0, 1), failure(2, 2, 3), success(1, 4, 5), success(2, 6, 7));

    assertViolations(check(List.of(sam(1), sam(2)), history), violation(G2_ORDER_PER_KEY, 2, 1));
  }

  @Test
  void overlappingRunsBreakG2() {
    assertViolations(
        check(List.of(sam(1), sam(2)), List.of(success(1, 0, 5), success(2, 4, 6))),
        violation(G2_ORDER_PER_KEY, 2, 1));
  }

  @Test
  void equalTimesFollowTheOrderOfTheHistory() {
    var arrivals = List.of(sam(1), sam(2));

    assertViolations(check(arrivals, List.of(success(1, 5, 5), success(2, 5, 5))));
    assertViolations(
        check(arrivals, List.of(failure(2, 5, 5), success(1, 5, 5), success(2, 6, 7))),
        violation(G2_ORDER_PER_KEY, 2, 1));
  }

  @Test
  void jumpAfterRepeatBreaksG5() {
    assertViolations(check(THREE, successes(1, 2, 3, 1, 3)), violation(G5_REPEATS_IN_ORDER, 1, 3));
  }

  @Test
  void endingOnRepeatBreaksG5() {
    assertViolations(check(THREE, successes(1, 2, 3, 2)), violation(G5_REPEATS_IN_ORDER, 2, 3));
  }

  @Test
  void repeatsAreOrderedByFinishNotByPlaceInTheHistory() {
    var history = List.of(success(3, 4, 5), success(1, 0, 1), success(2, 2, 3));

    assertViolations(check(THREE, history));
  }

  @Test
  void skippedEventInTheMiddleIsAllowed() {
    var history = List.of(success(1, 0, 1), failure(2, 2, 3), success(3, 5, 6));

    assertViolations(OrderChecker.check(THREE, history, Map.of(sam(2), at(4)), Set.of()));
  }

  @Test
  void eventSkippedAfterItSucceededIsAllowed() {
    var history = successes(1, 2, 3);
    history.add(failure(3, 6, 7));

    assertViolations(OrderChecker.check(THREE, history, Map.of(sam(3), at(8)), Set.of()));
  }

  @Test
  void skipDoesNotExcuseRunsThatStartedBeforeIt() {
    var early = List.of(success(1, 0, 1), failure(2, 2, 3), success(3, 4, 5));
    var skippedLater = Map.of(sam(2), at(20));

    assertViolations(
        OrderChecker.check(THREE, early, skippedLater, Set.of()),
        violation(G2_ORDER_PER_KEY, 3, 2),
        violation(G5_REPEATS_IN_ORDER, 1, 3));
    assertViolations(
        OrderChecker.check(THREE, successes(1, 2, 3, 1, 3), skippedLater, Set.of()),
        violation(G5_REPEATS_IN_ORDER, 1, 3));
  }

  @Test
  void runAfterLosingTheLeaseIsExcluded() {
    var history = successes(1, 2, 3);
    history.add(new Run(sam(1), at(3), at(9), true, true));

    assertEquals(new Report(List.of(), 0, 1), check(THREE, history));
  }

  @Test
  void excludedSuccessDoesNotHideALostEvent() {
    var history = List.of(new Run(sam(1), at(0), at(1), true, true));

    assertEquals(
        new Report(List.of(violation(G1_NO_LOSS, 1)), 0, 1), check(List.of(sam(1)), history));
  }

  @Test
  void heldEventsAtTheEndAreNotLost() {
    var history = List.of(success(1, 0, 1), failure(2, 2, 3));

    assertViolations(OrderChecker.check(THREE, history, Map.of(), Set.of(sam(2), sam(3))));
  }

  @Test
  void runPastAHeldEventBreaksOrder() {
    assertViolations(
        OrderChecker.check(THREE, successes(1, 3), Map.of(), Set.of(sam(2))),
        violation(G2_ORDER_PER_KEY, 3, 2),
        violation(G5_REPEATS_IN_ORDER, 1, 3));
  }

  @Test
  void keysAreJudgedSeparately() {
    var alex = new Event("Alex", 1);
    var history = successes(1, 2, 3, 2);
    history.add(new Run(alex, at(0), at(1), true, false));

    assertViolations(
        check(List.of(alex, sam(1), sam(2), sam(3)), history),
        violation(G5_REPEATS_IN_ORDER, 2, 3));
  }

  @Test
  void inconsistentInputIsRejected() {
    var one = List.of(sam(1));

    assertThrows(IllegalArgumentException.class, () -> check(one, successes(1, 2)));
    assertThrows(
        IllegalArgumentException.class, () -> check(List.of(sam(1), sam(1)), successes(1)));
    assertThrows(
        IllegalArgumentException.class,
        () -> OrderChecker.check(one, successes(1), Map.of(sam(2), at(0)), Set.of()));
    assertThrows(
        IllegalArgumentException.class,
        () -> OrderChecker.check(one, successes(1), Map.of(), Set.of(sam(2))));
    assertThrows(IllegalArgumentException.class, () -> success(1, 2, 1));
  }

  private static Report check(List<Event> arrivals, List<Run> history) {
    return OrderChecker.check(arrivals, history, Map.of(), Set.of());
  }

  private static void assertViolations(Report report, Violation... expected) {
    assertEquals(List.of(expected), report.violations());
  }

  private static Violation violation(Guarantee guarantee, long... numbers) {
    var events = new ArrayList<Event>();
    for (long number : numbers) {
      events.add(sam(number));
    }
    return new Violation(guarantee, "Sam", events);
  }

  private static List<Run> successes(long... numbers) {
    var runs = new ArrayList<Run>();
    for (long number : numbers) {
      runs.add(success(number, 2 * runs.size(), 2 * runs.size() + 1));
    }
    return runs;
  }

  private static Run success(long number, long start, long finish) {
    return new Run(sam(number), at(start), at(finish), true, false);
  }

  private static Run failure(long number, long start, long finish) {
    return new Run(sam(number), at(start), at(finish), false, false);
  }

  private static Event sam(long number) {
    return new Event("Sam", number);
  }

  private static Instant at(long millis) {
    return Instant.ofEpochMilli(millis);
  }
}
