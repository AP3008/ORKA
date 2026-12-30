package io.github.ap3008.orka.core.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.github.ap3008.orka.core.testing.InMemoryHoldStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.stream.LongStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class PartitionOwnerTest {

  private static final GroupPartition PARTITION = new GroupPartition("payments", "transfers", 3);

  private final InMemoryHoldStore memory = new InMemoryHoldStore();
  private final InterceptedStore store = new InterceptedStore(memory);
  private final List<Long> progress = new ArrayList<>();
  private final List<Long> runs = new ArrayList<>();
  private final Set<Long> failing = new HashSet<>();
  private Runnable beforeSaving = () -> {};
  private PartitionOwner owner;

  @BeforeEach
  void takeOver() {
    owner = takeOver(100);
  }

  private PartitionOwner takeOver(int maxAttempts) {
    var settings =
        new RetrySettings(
            Duration.ofSeconds(1), Duration.ofSeconds(60), maxAttempts, 10_000, () -> 0);
    return PartitionOwner.takeOver(
        store, PARTITION, 0, this::saveProgress, settings, (full, held) -> {});
  }

  @Test
  void g2LaterEventsOfAFailedKeyAreHeldAndOtherKeysRun() {
    failing.add(0L);

    arrive(0, "sam");
    arrive(1, "priya");
    arrive(2, "sam");

    assertEquals(List.of(0L, 1L), runs);
    assertEquals(List.of(0L, 2L), held());
    assertEquals(List.of(0L, 2L), progress);
    assertEquals(1, memory.heldEvent(PARTITION, 0).orElseThrow().attempts());
    assertEquals(0, memory.heldEvent(PARTITION, 2).orElseThrow().attempts());
    assertEquals(
        Duration.ofSeconds(1),
        memory.firstRetry(PARTITION, memory.heldEvent(PARTITION, 0).orElseThrow().keyHash()));
  }

  @Test
  void g2EventsWithoutAKeyAreHeldAlone() {
    failing.addAll(Set.of(0L, 1L));

    arrive(0, null);
    arrive(1, null);
    arrive(2, null);

    assertEquals(List.of(0L, 1L, 2L), runs);
    assertEquals(List.of(0L, 1L), held());
    assertEquals(2, memory.takeOver(PARTITION, 0).heldKeys().size());
  }

  @Test
  void g2KeyHashesNeverChange() {
    failing.addAll(Set.of(6L, 7L));

    arrive(6, "sam");
    arrive(7, null);

    assertEquals(
        "c954f53c554a7a9d0a70d6d65acf140a65e07a24605103d4d791b872ddda6d62", storedKeyHash(6));
    assertEquals(
        "c816debaeeeb89a064e854c2f264d2d7416231c7a6a0e7e2410e67ddea52177a", storedKeyHash(7));
  }

  @Test
  void g2LiftedHoldLetsTheNextEventRunAndFailAgain() {
    failing.addAll(Set.of(0L, 1L));
    arrive(0, "sam");
    memory.finish(PARTITION, 0);

    arrive(1, "sam");
    arrive(2, "sam");

    assertEquals(List.of(0L, 1L), runs);
    assertEquals(List.of(1L, 2L), held());
  }

  @Test
  void g5OldOwnerStoresNothing() {
    failing.addAll(Set.of(0L, 1L));
    arrive(0, "sam");
    memory.takeOver(PARTITION, 0);

    assertThrows(PartitionLostException.class, () -> arrive(1, "priya"));
    assertThrows(PartitionLostException.class, () -> arrive(2, "sam"));

    assertEquals(List.of(0L), held());
  }

  @Test
  void g2NewOwnerKnowsTheHolds() {
    failing.add(0L);
    arrive(0, "sam");

    owner = takeOver(100);
    arrive(0, "sam");
    arrive(1, "sam");

    assertEquals(List.of(0L), runs);
    assertEquals(List.of(0L, 1L), held());
  }

  @Test
  void healthyEventMakesNoStoreCallAndSavesNoProgress() {
    failing.add(0L);
    arrive(0, "sam");
    store.before = () -> fail("called the store");
    beforeSaving = () -> fail("saved progress");

    arrive(1, "priya");

    assertEquals(List.of(0L, 1L), runs);
  }

  @Test
  void healthyEventsMakeNoStoreCallOnceTheHoldIsLifted() {
    failing.add(0L);
    arrive(0, "sam");
    memory.finish(PARTITION, 0);
    arrive(1, "sam");
    store.before = () -> fail("called the store");
    beforeSaving = () -> fail("saved progress");

    arrive(2, "sam");

    assertEquals(List.of(0L, 1L, 2L), runs);
  }

  @Test
  void g5AppendWhoseAnswerWasLostIsNotRunByTheOwner() {
    failing.add(0L);
    arrive(0, "sam");
    store.after = PartitionOwnerTest::breakDown;
    assertFallback(1);
    store.after = () -> {};
    memory.finish(PARTITION, 0);
    memory.finish(PARTITION, 1);

    arrive(1, "sam");

    assertEquals(List.of(0L), runs);
  }

  @Test
  void g1FailedProgressSaveFallsBackBeforeStoring() {
    failing.add(0L);
    beforeSaving = PartitionOwnerTest::breakDown;
    assertFallback(0);
    assertEquals(List.of(), held());
    beforeSaving = () -> {};
    arrive(0, "sam");
    beforeSaving = PartitionOwnerTest::breakDown;
    assertFallback(1);
    assertEquals(List.of(0L), held());
    beforeSaving = () -> {};
    arrive(1, "sam");

    assertEquals(List.of(0L, 0L), runs);
    assertEquals(List.of(0L, 1L), held());
  }

  @Test
  void g1FailedStoreFallsBackAndTheEventCanBeOfferedAgain() {
    failing.add(0L);
    store.before = PartitionOwnerTest::breakDown;
    assertFallback(0);
    assertThrows(FallbackException.class, this::takeOver);
    store.before = () -> {};
    arrive(0, "sam");
    store.before = PartitionOwnerTest::breakDown;
    assertFallback(1);
    store.before = () -> {};
    arrive(1, "sam");

    assertEquals(List.of(0L, 0L), runs);
    assertEquals(List.of(0L, 1L), held());
  }

  @Test
  void g4HoldWhoseAnswerWasLostAndIsLiftedDoesNotComeBack() {
    failing.add(0L);
    store.after = PartitionOwnerTest::breakDown;
    assertFallback(0);
    store.after = () -> {};
    memory.finish(PARTITION, 0);

    arrive(0, "sam");
    arrive(1, "sam");

    assertEquals(List.of(0L, 1L), runs);
    assertEquals(0, memory.takeOver(PARTITION, 0).heldKeys().size());
  }

  @Test
  void g1OnlyAttemptNeedsAttentionAtOnceAndLaterEventsAreHeldBehindIt() {
    owner = takeOver(1);
    failing.add(0L);

    arrive(0, "sam");
    arrive(1, "sam");
    arrive(2, "priya");

    assertEquals(List.of(0L, 2L), runs);
    assertEquals(List.of(0L, 1L), held());
    assertTrue(needsAttention(0));
  }

  @Test
  void g1UnreadableEventNeedsAttentionAfterOneAttempt() {
    arriveThrowing(0, new UnreadableEventException(new IllegalStateException("not JSON")));
    arriveThrowing(1, new IllegalStateException(new UnreadableEventException(new Exception())));

    assertTrue(needsAttention(0));
    assertEquals(1, memory.heldEvent(PARTITION, 0).orElseThrow().attempts());
    assertEquals("java.lang.IllegalStateException: not JSON", errorAt(0));
    assertFalse(needsAttention(1));
  }

  @Test
  void g1NeedsAttentionWhoseAnswerWasLostStays() {
    owner = takeOver(1);
    failing.add(0L);
    store.after = PartitionOwnerTest::breakDown;
    assertFallback(0);
    store.after = () -> {};

    arrive(0, "sam");

    assertEquals(List.of(0L), runs);
    assertTrue(needsAttention(0));
    assertEquals(1, memory.heldEvent(PARTITION, 0).orElseThrow().attempts());
  }

  @Test
  void g1ErrorTextIsCutAndHoldsOnlyWhatAnyStoreCanKeep() {
    String type = "java.lang.IllegalStateException: ";

    arriveThrowing(0, new IllegalStateException("\0a\0b".repeat(2_500)));
    arriveThrowing(1, new IllegalStateException("\ud83d\ude00".repeat(2_500)));
    arriveThrowing(2, new IllegalStateException("\ude00 broken \ud83d"));

    assertEquals(type + "ab".repeat(483) + "a", errorAt(0));
    assertEquals(type + "\ud83d\ude00".repeat(483) + "?", errorAt(1));
    assertEquals(type + "? broken ?", errorAt(2));
  }

  @Test
  void g1ErrorTextIsKeptAndABrokenExceptionStillHoldsTheEvent() {
    var broken =
        new IllegalStateException() {
          @Override
          public String getMessage() {
            throw new IllegalArgumentException();
          }
        };

    arriveThrowing(0, new IllegalStateException("no funds"));
    arriveThrowing(1, new IllegalStateException());
    arriveThrowing(2, broken);

    assertEquals("java.lang.IllegalStateException: no funds", errorAt(0));
    assertEquals("java.lang.IllegalStateException", errorAt(1));
    assertEquals(broken.getClass().getName(), errorAt(2));
  }

  @Test
  void g1AnyThrowableHoldsTheEventExceptOutOfMemory() {
    PartitionOwner.Handler outOfMemory =
        () -> {
          throw new OutOfMemoryError();
        };
    assertThrows(OutOfMemoryError.class, () -> owner.arrived(event(0, "sam"), outOfMemory));
    assertEquals(List.of(), held());

    owner.arrived(
        event(0, "sam"),
        () -> {
          throw new StackOverflowError();
        });
    assertEquals(List.of(0L), held());
  }

  private void arriveThrowing(long position, Exception failure) {
    owner.arrived(
        event(position, null),
        () -> {
          throw failure;
        });
  }

  private boolean needsAttention(long position) {
    return memory.needsAttention(
        PARTITION, memory.heldEvent(PARTITION, position).orElseThrow().keyHash());
  }

  private String errorAt(long position) {
    return memory.heldEvent(PARTITION, position).orElseThrow().error();
  }

  private void assertFallback(long position) {
    assertThrows(FallbackException.class, () -> arrive(position, "sam"));
  }

  private static void breakDown() {
    throw new IllegalStateException();
  }

  private void arrive(long position, String key) {
    owner.arrived(
        event(position, key),
        () -> {
          runs.add(position);
          if (failing.contains(position)) {
            throw new IllegalStateException();
          }
        });
  }

  private static RawEvent event(long position, String key) {
    return new RawEvent(position, 0, key == null ? null : key.getBytes(UTF_8), null, List.of());
  }

  private void saveProgress(long position) {
    beforeSaving.run();
    progress.add(position);
  }

  private List<Long> held() {
    return LongStream.range(0, 10)
        .filter(position -> memory.heldEvent(PARTITION, position).isPresent())
        .boxed()
        .toList();
  }

  private String storedKeyHash(long position) {
    return HexFormat.of().formatHex(memory.heldEvent(PARTITION, position).orElseThrow().keyHash());
  }
}
