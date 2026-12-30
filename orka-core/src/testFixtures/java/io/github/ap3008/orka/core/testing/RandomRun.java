package io.github.ap3008.orka.core.testing;

import static java.util.stream.Collectors.toCollection;
import static java.util.stream.Collectors.toSet;

import io.github.ap3008.orka.core.internal.FallbackException;
import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.LeaseStore;
import io.github.ap3008.orka.core.internal.LeaseStore.Lease;
import io.github.ap3008.orka.core.internal.OperatorStore.HeldKey;
import io.github.ap3008.orka.core.internal.PartitionLostException;
import io.github.ap3008.orka.core.internal.PartitionOwner;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.core.internal.RetrySettings;
import io.github.ap3008.orka.core.internal.SeededRetrySettings;
import io.github.ap3008.orka.core.internal.SkipRefusedException;
import io.github.ap3008.orka.core.internal.SkipRefusedException.Refusal;
import io.github.ap3008.orka.core.internal.Timing;
import io.github.ap3008.orka.core.internal.Worker;
import io.github.ap3008.orka.core.testing.OrderChecker.Event;
import io.github.ap3008.orka.core.testing.OrderChecker.Report;
import io.github.ap3008.orka.core.testing.OrderChecker.Run;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Runs the real {@link PartitionOwner} and {@link Worker} through one random schedule, which its
 * seed decides. Kafka is a list of events, a saved progress and one current instance.
 *
 * <p>An instance is a process with one owner, two workers and an operator, each on its own thread.
 * Only one thread runs at a time. It stops at every {@link #pause}, and the seed picks which one
 * goes on. Time is simulated too, so the same seed always gives the same history.
 *
 * <p><b>Which runs of the handler are left out of the order check</b> (G5 allows it only for a
 * process that has lost its partition or its lease). A run is left out exactly if, when it
 * finishes:
 *
 * <ul>
 *   <li>it is an owner's, and an instance that Kafka chose later has taken over in the store. Being
 *       replaced in Kafka is not enough.
 *   <li>it is a worker's, and another worker has claimed the key since, or a takeover has found a
 *       replay or an operator has skipped the event since. An expired lease is not enough.
 * </ul>
 *
 * <p>A worker that claims a key whose lease is still live fails the run at once. Otherwise broken
 * leases would only lead to more runs that are left out. The same goes for a worker that claims a
 * key of a partition that is replaying, for a skip in either case, and for a skip of an event that
 * is not its key's oldest held one. A skipped event must never run again, unless that run is left
 * out.
 *
 * <p><b>What a replay allows:</b> nothing extra in the order check. After progress was moved back,
 * a key's older events may repeat, and from there no event may be jumped, as after a crash (G5).
 * Beyond that check, every event at or after the new progress must succeed once more, or be held in
 * the end, unless it was skipped. Successes before an instance took over from that progress don't
 * count. A replay that starts although nobody moved progress back fails the run. There is one
 * exception: an event stored exactly at the new progress, if no later one is stored. That looks
 * like a crash, so a handled event there is skipped.
 *
 * <p><b>What these runs can't show:</b> a store call that waits for another one and then goes on,
 * because it fails instead; and a worker that gives up its lease after 100 events, because a run
 * has at most 22.
 */
public final class RandomRun {

  /** What can happen in a run. A test counts these, to show that its runs aren't harmless. */
  public enum Happening {
    HANDLER_FAILED,
    CRASH,
    TAKEOVER,
    FREEZE,
    LEASE_EXPIRED_WHILE_RUNNING,
    STORE_CALL_FAILED,
    STORED_BUT_ANSWER_LOST,
    OTHER_ANSWER_LOST,
    STORED_LATE,
    OTHER_COMMITTED_LATE,
    BLOCKED_BY_OPEN_TRANSACTION,
    PROGRESS_SAVED_AFTER_EVENT,
    PROGRESS_REFUSED,
    PROGRESS_MOVED_BACK,
    REPLAY_FOUND,
    REPLAY_ENDED,
    LEASE_LOST_TO_A_REPLAY,
    PARTITION_LOST,
    HOLD_LIFTED,
    NEEDS_ATTENTION,
    SKIPPED,
    SKIP_REFUSED_WHILE_RUNNING,
    SKIP_REFUSED_WHILE_REPLAYING,
    SKIP_REFUSED_AS_TOO_LATE,
    REPEATED,
    OWNER_RUN_LEFT_OUT,
    WORKER_RUN_LEFT_OUT
  }

  /**
   * How a run ended.
   *
   * @param stranded the positions of held events whose key is not on hold (G4)
   * @param notRunAgain the positions of events that a replay left out
   * @param runAfterSkip the positions of events that ran although they were skipped before
   * @param history every step, in order
   */
  public record Result(
      long seed,
      Report report,
      Set<Long> stranded,
      Set<Long> notRunAgain,
      Set<Long> runAfterSkip,
      Map<Happening, Integer> happenings,
      List<String> history) {

    public boolean isClean() {
      return report.violations().isEmpty()
          && stranded.isEmpty()
          && notRunAgain.isEmpty()
          && runAfterSkip.isEmpty();
    }

    @Override
    public String toString() {
      return "Seed "
          + seed
          + ": "
          + report
          + ", stranded "
          + stranded
          + ", not run again "
          + notRunAgain
          + ", run after a skip "
          + runAfterSkip
          + "\n"
          + String.join("\n", history);
    }
  }

  private static final double HANDLER_FAILS = 0.45;
  private static final double FEW_ATTEMPTS = 0.25;
  private static final double CRASHES = 0.01;
  private static final double TAKEN_OVER = 0.01;
  private static final double MOVES_BACK = 0.01;
  private static final double LEASES_EXPIRE = 0.03;
  private static final double STORE_CALL_GOES_WRONG = 0.15;
  private static final double COMMITS_LATE = 0.04;
  private static final double SAVES_PROGRESS = 0.5;

  private static final int WORKERS = 2;
  private static final int LONGEST_SECONDS_BETWEEN_SKIPS = 60;
  private static final int MOST_INSTANCES = 3;
  private static final int MOST_STEPS_TO_FINISH = 20_000;
  private static final int MOST_MICROS_PER_STEP = 200_000;
  private static final int LONGEST_FREEZE_SECONDS = 40;
  private static final Duration LONGER_THAN_A_LEASE = Duration.ofSeconds(31);
  private static final Duration POLL = Duration.ofSeconds(1);

  /** One application instance. Kafka gives the partition to the one that started last. */
  private static final class Instance {
    final int number;
    final List<Actor> actors = new ArrayList<>();
    boolean waitsForEvents;

    /** The next event to deliver. An instance that is frozen may have fetched it long ago. */
    long position;

    /** How often someone had moved progress back when this instance last read it. */
    int movesSeen;

    /** Until then, none of its threads does anything. */
    Instant frozenUntil = Instant.EPOCH;

    Instance(int number) {
      this.number = number;
    }
  }

  /** One thread of an instance, and what it waits for. */
  private static final class Actor {
    final Instance instance;
    final String name;
    final Semaphore turn = new Semaphore(0);
    BooleanSupplier ready = () -> true;
    boolean killed;
    boolean runsHandler;
    boolean ended;

    /** Null unless this is a worker that has claimed a key. */
    Lease lease;

    /** Null unless a worker's lease is being renewed. */
    Runnable renewal;

    Duration renewEvery;
    Instant nextRenewal;

    Actor(Instance instance, String name) {
      this.instance = instance;
      this.name = "instance " + instance.number + " " + name;
    }
  }

  /** Kafka saves progress only for the current instance. */
  private static final class ProgressRefused extends RuntimeException {
    private static final long serialVersionUID = 1L;
  }

  /**
   * The process died. The owner and the worker take it for a failure if the handler throws it, but
   * then their next call throws it again.
   */
  private static final class Crash extends Error {
    private static final long serialVersionUID = 1L;
  }

  private static final class HandlerFailed extends Exception {
    private static final long serialVersionUID = 1L;
  }

  /** What a store call did, for the counts. */
  private enum Change {
    NOTHING,
    STORED_EVENT,
    OTHER
  }

  /** The last claim of a key, as the store must see it. */
  private record LiveLease(UUID token, Instant until) {}

  /** Someone moved progress back to a position. */
  private static final class MovedBack {
    final long position;

    /** When the first instance took over that had read the progress since. */
    Instant noticed = Instant.MAX;

    /** That instance found one stored event, exactly at the position. */
    boolean looksLikeACrash;

    MovedBack(long position) {
      this.position = position;
    }
  }

  private static final class StoreFailed extends RuntimeException {
    private static final long serialVersionUID = 1L;
  }

  private final long seed;
  private final SplittableRandom random;
  private final RandomRunStore store;
  private final RetrySettings settings;
  private final GroupPartition partition;
  private final HoldStore holdStore = new UnreliableHoldStore();
  private final LeaseStore leaseStore = new UnreliableLeaseStore();

  private final List<Event> log = new ArrayList<>();
  private final List<Run> runs = new ArrayList<>();
  private final List<String> history = new ArrayList<>();
  private final Map<Happening, Integer> happenings = new EnumMap<>(Happening.class);

  private final List<Instance> instances = new ArrayList<>();
  private final Semaphore stepDone = new Semaphore(0);

  /** The process whose step this is, or null while a lease is renewed. */
  private Actor running;

  /** Who does this step, for the history. */
  private String who = "";

  private Throwable unexpected;

  private Instant now = Instant.EPOCH;
  private boolean calm;
  private int arrived;
  private long progress;
  private Instance current;
  private int started;

  /** The instance whose epoch is the highest, and the last started one that has taken over. */
  private int epochHolder;

  private int newestOwner;

  /** The last claim of each key, until its worker has given it up. */
  private final Map<ByteBuffer, LiveLease> leases = new HashMap<>();

  /** When each skip took effect. */
  private final Map<Event, Instant> skipped = new HashMap<>();

  private boolean replaying;
  private final Set<UUID> lostToAReplay = new HashSet<>();
  private final List<MovedBack> movesBack = new ArrayList<>();

  /** How many moves back can't start a replay any more: it is over, or there was none. */
  private int settledMoves;

  /** What the transaction that is still open changes, or null if there is none. */
  private Runnable lateEffect;

  private RandomRun(long seed, Function<RandomRun, RandomRunStore> store) {
    this.seed = seed;
    this.random = new SplittableRandom(seed);
    this.store = store.apply(this);
    this.settings =
        SeededRetrySettings.of(
            Duration.ofSeconds(1),
            Duration.ofSeconds(4),
            chance(FEW_ATTEMPTS) ? 3 : 100,
            () -> random.nextDouble(-1, 1));
    this.partition = this.store.partition();
  }

  /** Runs one seed until every event is handled or held. */
  public static Result of(long seed, Function<RandomRun, RandomRunStore> store) {
    var run = new RandomRun(seed, store);
    try {
      return run.run();
    } catch (Throwable failure) {
      throw new AssertionError("Seed " + seed + "\n" + String.join("\n", run.history), failure);
    }
  }

  /** The simulated time. */
  public InstantSource clock() {
    return () -> now;
  }

  /** Ends this process's step. Returns when it is picked again. */
  public void pause() {
    waitUntil(() -> true);
  }

  private Result run() {
    int events = random.nextInt(8, 23);
    int keys = random.nextInt(2, 4);
    int steps = random.nextInt(100, 901);
    for (int position = 0; position < events; position++) {
      log.add(new Event("key" + random.nextInt(keys), position));
    }
    start();
    for (int step = 0; step < steps; step++) {
      arrived = 1 + step * events / steps;
      disturb();
      step();
    }
    calm = true;
    arrived = events;
    if (lateEffect != null) {
      commitLate();
    }
    for (int step = 0; !isFinished(step); step++) {
      if (step == MOST_STEPS_TO_FINISH) {
        throw new AssertionError("Not everything finished");
      }
      step();
    }
    var result = result();
    List.copyOf(instances).forEach(this::kill);
    return result;
  }

  /** The store is only asked now and then, because that is slow on PostgreSQL. */
  private boolean isFinished(int step) {
    return step % 20 == 0
        && current.waitsForEvents
        && store.holds().equals(store.holdsThatNeedAttention());
  }

  private Result result() {
    var holds = store.holds();
    var held = store.heldEvents();
    var stranded =
        held.stream()
            .filter(event -> !holds.contains(ByteBuffer.wrap(event.keyHash())))
            .map(event -> event.event().position())
            .collect(toCollection(TreeSet::new));
    var heldEvents =
        held.stream().map(event -> log.get((int) event.event().position())).collect(toSet());
    var report = OrderChecker.check(log, runs, skipped, heldEvents);
    if (report.repeats() > 0) {
      happenings.put(Happening.REPEATED, report.repeats());
    }
    return new Result(
        seed,
        report,
        stranded,
        notRunAgain(heldEvents),
        runAfterSkip(),
        new EnumMap<>(happenings),
        List.copyOf(history));
  }

  private Set<Long> notRunAgain(Set<Event> held) {
    var missing = new TreeSet<Long>();
    for (var moved : movesBack) {
      log.stream()
          .filter(event -> event.number() >= moved.position)
          .filter(event -> event.number() != moved.position || !moved.looksLikeACrash)
          .filter(event -> !held.contains(event) && !skipped.containsKey(event))
          .filter(event ->
              runs.stream()
                  .filter(run -> run.event().equals(event))
                  .filter(run -> run.succeeded() && !run.ownershipLost())
                  .allMatch(run -> run.finish().isBefore(moved.noticed)))
          .forEach(event -> missing.add(event.number()));
    }
    return missing;
  }

  private Set<Long> runAfterSkip() {
    return runs.stream()
        .filter(run -> !run.ownershipLost())
        .filter(run -> run.start().isAfter(skipped.getOrDefault(run.event(), Instant.MAX)))
        .map(run -> run.event().number())
        .collect(toCollection(TreeSet::new));
  }

  private void disturb() {
    if (lateEffect != null && chance(COMMITS_LATE)) {
      commitLate();
    }
    if (chance(CRASHES)) {
      var instance = pick(instances);
      who = "instance " + instance.number;
      note(Happening.CRASH, "crashes");
      kill(instance);
      if (instance == current) {
        start();
      }
    }
    if (chance(TAKEN_OVER) && instances.size() < MOST_INSTANCES) {
      who = "instance " + current.number;
      note(Happening.TAKEOVER, "loses the partition in Kafka");
      if (random.nextBoolean()) {
        current.frozenUntil = now.plusSeconds(random.nextInt(LONGEST_FREEZE_SECONDS));
        note(Happening.FREEZE, "freezes until " + current.frozenUntil);
      }
      start();
    }
    if (progress > 0 && chance(MOVES_BACK)) {
      kill(current);
      progress = random.nextLong(progress);
      movesBack.add(new MovedBack(progress));
      who = "someone";
      note(Happening.PROGRESS_MOVED_BACK, "moves progress back to " + progress);
      start();
    }
    if (chance(LEASES_EXPIRE)) {
      boolean isAnyRunning =
          actors().stream().anyMatch(actor -> actor.renewal != null && actor.runsHandler);
      if (isAnyRunning) {
        now = now.plus(LONGER_THAN_A_LEASE);
        actors().stream()
            .filter(actor -> actor.renewal != null)
            .forEach(actor -> actor.nextRenewal = now.plus(actor.renewEvery));
        who = "every lease";
        note(Happening.LEASE_EXPIRED_WHILE_RUNNING, "expires");
      }
    }
  }

  private void start() {
    var instance = new Instance(++started);
    current = instance;
    instances.add(instance);
    start(instance, "owner", () -> own(instance));
    for (int i = 1; i <= WORKERS; i++) {
      start(instance, "worker " + i, this::work);
    }
    start(instance, "operator", this::operate);
  }

  private void start(Instance instance, String name, Runnable body) {
    var actor = new Actor(instance, name);
    instance.actors.add(actor);
    Thread.ofVirtual()
        .start(() -> {
          actor.turn.acquireUninterruptibly();
          try {
            if (!actor.killed) {
              body.run();
            }
          } catch (Throwable failure) {
            if (!(failure instanceof Crash)) {
              unexpected = failure;
            }
          }
          actor.ended = true;
          stepDone.release();
        });
  }

  /** Unwinds the instance's threads. None of them can change the store or progress. */
  private void kill(Instance instance) {
    instances.remove(instance);
    for (var actor : instance.actors) {
      actor.killed = true;
      if (!actor.ended) {
        letRun(actor);
      }
    }
  }

  private List<Actor> actors() {
    return instances.stream().flatMap(instance -> instance.actors.stream()).toList();
  }

  private void step() {
    now = now.plusNanos(1_000L * random.nextInt(1, MOST_MICROS_PER_STEP));
    var actions = new ArrayList<Runnable>();
    for (var actor : actors()) {
      if (actor.instance.frozenUntil.isAfter(now)) {
        continue;
      }
      if (!actor.ended && actor.ready.getAsBoolean()) {
        actions.add(() -> letRun(actor));
      }
      if (actor.renewal != null && !actor.nextRenewal.isAfter(now)) {
        actions.add(() -> renew(actor));
      }
    }
    if (!actions.isEmpty()) {
      pick(actions).run();
    }
  }

  private void letRun(Actor actor) {
    running = actor;
    who = actor.name;
    actor.turn.release();
    stepDone.acquireUninterruptibly();
    running = null;
    if (unexpected != null) {
      throw new AssertionError("A process ended", unexpected);
    }
  }

  private void renew(Actor actor) {
    actor.nextRenewal = now.plus(actor.renewEvery);
    who = actor.name;
    actor.renewal.run();
  }

  /** Does nothing while a lease is renewed: that is one step, beside the worker's own. */
  private void waitUntil(BooleanSupplier ready) {
    var actor = running;
    if (actor == null) {
      return;
    }
    if (!actor.killed) {
      actor.ready = ready;
      stepDone.release();
      actor.turn.acquireUninterruptibly();
    }
    if (actor.killed) {
      throw new Crash();
    }
  }

  private void waitFor(Duration duration) {
    var end = now.plus(duration);
    waitUntil(() -> !now.isBefore(end));
  }

  /**
   * Does what the consumer thread of an instance does. If the store says that the partition is lost
   * but Kafka doesn't, an older instance woke up in the middle of its takeover. Kafka won't deliver
   * the event to anyone else, so this instance takes over again.
   */
  private void own(Instance instance) {
    instance.position = progress;
    while (true) {
      try {
        var owner =
            PartitionOwner.takeOver(
                holdStore,
                partition,
                () -> savedProgress(instance),
                position -> saveProgress(instance, position),
                settings,
                (almostFull, heldEvents) -> {});
        deliver(instance, owner);
        return;
      } catch (FallbackException failure) {
        if (failure.getCause() instanceof ProgressRefused) {
          return;
        }
        waitFor(POLL);
      } catch (PartitionLostException lost) {
        if (instance != current) {
          return;
        }
      }
    }
  }

  /**
   * If the instance delivers from an earlier position, progress is moved back to it first. Kafka
   * refuses that if the instance is no longer current.
   */
  private long savedProgress(Instance instance) {
    if (instance.position < progress) {
      saveProgress(instance, instance.position);
    }
    instance.movesSeen = movesBack.size();
    return progress;
  }

  /**
   * Returns once Kafka has refused to save progress, because this instance is no longer current.
   * Until then, an instance that was replaced doesn't know it and carries on.
   */
  private void deliver(Instance instance, PartitionOwner owner) {
    while (true) {
      long next = instance.position;
      instance.waitsForEvents = next == log.size();
      waitUntil(() -> next < arrived);
      var event = event(next);
      try {
        owner.arrived(event, () -> handle(event, () -> newestOwner > instance.number));
        instance.position++;
        if (chance(SAVES_PROGRESS)) {
          saveProgress(instance, instance.position);
          count(Happening.PROGRESS_SAVED_AFTER_EVENT);
        }
      } catch (ProgressRefused replaced) {
        return;
      } catch (FallbackException failure) {
        if (failure.getCause() instanceof ProgressRefused) {
          return;
        }
        waitFor(POLL);
      }
    }
  }

  private void saveProgress(Instance instance, long position) {
    pause();
    if (instance != current) {
      note(Happening.PROGRESS_REFUSED, "can't save progress " + position);
      throw new ProgressRefused();
    }
    progress = position;
    note("saves progress " + position);
  }

  private RawEvent event(long position) {
    byte[] key = log.get((int) position).key().getBytes(StandardCharsets.UTF_8);
    return new RawEvent(position, 0, "CreateTime", null, key, null, List.of());
  }

  private void work() {
    var actor = running;
    var worker =
        new Worker(
            leaseStore,
            partition.group(),
            partition.topic(),
            (unused, event) -> {
              var lease = actor.lease;
              handle(event, () -> !isCurrent(lease));
            },
            new SimulatedTiming(actor),
            settings);
    while (true) {
      boolean foundWork = false;
      try {
        foundWork = worker.round();
      } catch (StoreFailed e) {
        note("ends its round");
      } catch (InterruptedException e) {
        throw new AssertionError(e);
      }
      if (!foundWork) {
        waitFor(POLL);
      }
    }
  }

  /**
   * Skips the event that a list showed as a key's oldest some time ago. If the answer is lost, the
   * operator does the same again.
   */
  private void operate() {
    while (true) {
      waitFor(Duration.ofSeconds(random.nextInt(LONGEST_SECONDS_BETWEEN_SKIPS)));
      if (calm) {
        return;
      }
      var keys =
          store
              .operatorStore()
              .list(partition.group(), partition.topic(), false, null, Integer.MAX_VALUE);
      if (!keys.isEmpty()) {
        var key = pick(keys);
        boolean answered = false;
        while (!answered) {
          pause();
          try {
            skip(key);
            answered = true;
          } catch (StoreFailed failure) {
            waitFor(POLL);
          }
        }
      }
    }
  }

  private void skip(HeldKey key) {
    long position = key.oldestPosition();
    var calledAt = now;
    var oldest =
        store.heldEvents().stream()
            .filter(held -> Arrays.equals(held.keyHash(), key.keyHash()))
            .mapToLong(held -> held.event().position())
            .min();
    call(
        "skipping event " + position,
        () -> {
          try {
            store
                .operatorStore()
                .skip(partition, key.keyHash(), position, "Ada", "event " + position);
            return Optional.<Refusal>empty();
          } catch (SkipRefusedException refused) {
            return Optional.of(refused.refusal());
          }
        },
        refusal -> refusal.isPresent() ? Change.NOTHING : Change.OTHER,
        refusal -> {
          if (refusal.isPresent()) {
            note(
                switch (refusal.get()) {
                  case RUNNING -> Happening.SKIP_REFUSED_WHILE_RUNNING;
                  case REPLAYING -> Happening.SKIP_REFUSED_WHILE_REPLAYING;
                  case NOT_ON_HOLD, NOT_OLDEST -> Happening.SKIP_REFUSED_AS_TOO_LATE;
                  case BLANK_OPERATOR, BLANK_REASON -> throw new AssertionError(refusal);
                },
                "is refused: " + refusal.get());
            return;
          }
          note(Happening.SKIPPED, "has skipped it");
          if (!oldest.equals(OptionalLong.of(position))) {
            throw new AssertionError("It was not the key's oldest held event");
          }
          if (replaying) {
            throw new AssertionError("The partition is replaying");
          }
          var last = leases.remove(ByteBuffer.wrap(key.keyHash()));
          if (last != null && last.until().isAfter(calledAt)) {
            throw new AssertionError("The key's lease is still live");
          }
          if (skipped.put(log.get((int) position), now) != null) {
            throw new AssertionError("The event was skipped before");
          }
        });
  }

  private void handle(RawEvent event, BooleanSupplier ownershipLost) throws HandlerFailed {
    pause();
    var start = now;
    note("starts event " + event.position());
    boolean succeeded = false;
    running.runsHandler = true;
    try {
      pause();
      succeeded = calm || !chance(HANDLER_FAILS);
    } finally {
      running.runsHandler = false;
      boolean lost = ownershipLost.getAsBoolean();
      var arrival = log.get((int) event.position());
      runs.add(new Run(arrival, start, now, succeeded, lost));
      note(
          (succeeded ? "finishes" : "fails")
              + " event "
              + event.position()
              + " of "
              + arrival.key()
              + (lost ? ", but has lost it" : ""));
      if (lost && running.lease != null && lostToAReplay.contains(running.lease.token())) {
        count(Happening.LEASE_LOST_TO_A_REPLAY);
      }
      if (lost) {
        count(running.lease == null ? Happening.OWNER_RUN_LEFT_OUT : Happening.WORKER_RUN_LEFT_OUT);
      }
    }
    if (!succeeded) {
      count(Happening.HANDLER_FAILED);
      throw new HandlerFailed();
    }
  }

  /**
   * One store call. Its caller pauses first, so it is one step. It can fail before it does
   * anything, or take effect with its answer lost. Where the store supports it, it can also commit
   * after its caller was told that it failed. Until then, a call that needs the same rows fails
   * too, as if it had waited too long.
   *
   * @param change what the call did, given its result
   * @param effect what it changes for this simulation, once it has committed
   */
  private <T> T call(
      String name, Supplier<T> transaction, Function<T, Change> change, Consumer<T> effect) {
    boolean goesWrong = !calm && chance(STORE_CALL_GOES_WRONG);
    if (goesWrong && chance(1 / 3.0)) {
      note(Happening.STORE_CALL_FAILED, name + " fails");
      throw new StoreFailed();
    }
    boolean late = goesWrong && store.canCommitLate() && lateEffect == null && random.nextBoolean();
    if (late) {
      store.keepNextTransactionOpen();
    }
    T result;
    try {
      result = transaction.get();
    } catch (PartitionLostException lost) {
      note(Happening.PARTITION_LOST, name + " finds the partition lost");
      if (epochHolder == running.instance.number) {
        throw new AssertionError("Nobody else has taken over", lost);
      }
      throw lost;
    } catch (RuntimeException failure) {
      if (lateEffect == null || !store.isLockTimeout(failure)) {
        throw new AssertionError(name + " failed on its own", failure);
      }
      note(Happening.BLOCKED_BY_OPEN_TRANSACTION, name + " fails behind the open transaction");
      throw new StoreFailed();
    }
    var changed = change.apply(result);
    boolean stored = changed == Change.STORED_EVENT;
    if (late && changed == Change.NOTHING) {
      store.commitLate();
    } else if (late) {
      lateEffect =
          () -> {
            count(stored ? Happening.STORED_LATE : Happening.OTHER_COMMITTED_LATE);
            effect.accept(result);
          };
      note(name + " fails, and will commit late");
      throw new StoreFailed();
    }
    note(name);
    effect.accept(result);
    if (goesWrong) {
      note(name + " doesn't get its answer");
      if (changed != Change.NOTHING) {
        count(stored ? Happening.STORED_BUT_ANSWER_LOST : Happening.OTHER_ANSWER_LOST);
      }
      throw new StoreFailed();
    }
    return result;
  }

  private void commitLate() {
    who = "the open transaction";
    store.commitLate();
    note("commits");
    lateEffect.run();
    lateEffect = null;
  }

  private boolean isCurrent(Lease lease) {
    var last = leases.get(key(lease));
    return last != null && last.token().equals(lease.token());
  }

  private static ByteBuffer key(Lease lease) {
    return ByteBuffer.wrap(lease.keyHash());
  }

  private boolean chance(double probability) {
    return random.nextDouble() < probability;
  }

  private <T> T pick(List<T> from) {
    return from.get(random.nextInt(from.size()));
  }

  private void count(Happening happening) {
    happenings.merge(happening, 1, Integer::sum);
  }

  private void note(Happening happening, String text) {
    count(happening);
    note(text);
  }

  private void note(String text) {
    history.add(now + " " + who + " " + text);
  }

  private final class SimulatedTiming implements Timing {
    private final Actor actor;

    SimulatedTiming(Actor actor) {
      this.actor = actor;
    }

    @Override
    public Runnable every(Duration interval, Runnable action) {
      actor.renewEvery = interval;
      actor.nextRenewal = now.plus(interval);
      actor.renewal = action;
      return () -> actor.renewal = null;
    }

    @Override
    public void sleep(Duration duration) {
      waitFor(duration);
    }
  }

  private final class UnreliableHoldStore implements HoldStore {

    @Override
    public long raiseEpoch(GroupPartition id) {
      pause();
      int instance = running.instance.number;
      return call(
          "raising the epoch",
          () -> store.holdStore().raiseEpoch(id),
          epoch -> Change.OTHER,
          epoch -> {
            epochHolder = instance;
            newestOwner = Math.max(newestOwner, instance);
          });
    }

    @Override
    public Takeover takeOver(GroupPartition id, long epoch, long savedProgress) {
      pause();
      var instance = running.instance;
      return call(
          "taking over from " + savedProgress,
          () -> store.holdStore().takeOver(id, epoch, savedProgress),
          takeover -> Change.OTHER,
          takeover -> {
            boolean wentOn = replaying;
            replaying = takeover.replayUntil() != null;
            if (replaying) {
              if (!wentOn && movesBack.size() == settledMoves) {
                throw new AssertionError("Nobody moved progress back");
              }
              note(Happening.REPLAY_FOUND, "is replaying until " + takeover.replayUntil());
              leases.values().forEach(lease -> lostToAReplay.add(lease.token()));
              leases.clear();
            } else {
              settledMoves = Math.max(settledMoves, instance.movesSeen);
            }
            movesBack.stream()
                .limit(instance.movesSeen)
                .filter(moved -> moved.noticed.equals(Instant.MAX))
                .forEach(moved -> {
                  moved.noticed = now;
                  moved.looksLikeACrash =
                      !replaying && takeover.storedPositions().equals(Set.of(moved.position));
                });
          });
    }

    @Override
    public void endReplay(GroupPartition id, long epoch) {
      pause();
      var instance = running.instance;
      call(
          "ending the replay",
          () -> {
            store.holdStore().endReplay(id, epoch);
            return true;
          },
          ended -> Change.OTHER,
          ended -> {
            if (replaying) {
              happenings.merge(Happening.REPLAY_ENDED, 1, Integer::sum);
            }
            replaying = false;
            settledMoves = Math.max(settledMoves, instance.movesSeen);
          });
    }

    @Override
    public Count count(GroupPartition id, long epoch, byte[] keyHash, RawEvent event) {
      pause();
      return call(
          "counting the held events",
          () -> store.holdStore().count(id, epoch, keyHash, event),
          counted -> Change.NOTHING,
          counted -> {});
    }

    @Override
    public boolean append(GroupPartition id, long epoch, byte[] keyHash, RawEvent event) {
      pause();
      return call(
          "appending event " + event.position(),
          () -> store.holdStore().append(id, epoch, keyHash, event),
          stored -> stored ? Change.STORED_EVENT : Change.NOTHING,
          stored -> note(stored ? "has stored it" : "finds no hold"));
    }

    @Override
    public void hold(
        GroupPartition id,
        long epoch,
        byte[] keyHash,
        RawEvent event,
        String error,
        Duration firstRetry) {
      pause();
      call(
          "holding event " + event.position(),
          () -> {
            store.holdStore().hold(id, epoch, keyHash, event, error, firstRetry);
            return true;
          },
          held -> Change.STORED_EVENT,
          held -> {});
    }
  }

  /** A lease runs from the time of the call, even if that commits late. */
  private final class UnreliableLeaseStore implements LeaseStore {

    @Override
    public Lease claim(String group, String topic, Duration length) {
      pause();
      var claimedAt = now;
      var lease =
          call(
              "claiming",
              () -> store.leaseStore().claim(group, topic, length),
              claimed -> claimed == null ? Change.NOTHING : Change.OTHER,
              claimed -> {
                if (claimed != null) {
                  note("has claimed event " + claimed.event().position());
                  if (replaying) {
                    throw new AssertionError("The partition is replaying");
                  }
                  var last =
                      leases.put(
                          key(claimed), new LiveLease(claimed.token(), claimedAt.plus(length)));
                  if (last != null && last.until().isAfter(claimedAt)) {
                    throw new AssertionError("The key's lease is still live");
                  }
                }
              });
      running.lease = lease;
      return lease;
    }

    @Override
    public void renew(Lease lease, Duration length) {
      var until = now.plus(length);
      call(
          "renewing the lease for event " + lease.event().position(),
          () -> {
            store.leaseStore().renew(lease, length);
            return true;
          },
          renewed -> Change.OTHER,
          renewed -> extend(lease, until));
    }

    @Override
    public Lease succeeded(Lease lease, Duration leaseForNext) {
      pause();
      var calledAt = now;
      var next =
          call(
              "recording the success of event " + lease.event().position(),
              () -> store.leaseStore().succeeded(lease, leaseForNext),
              following -> Change.OTHER,
              following -> {
                if (following != null) {
                  extend(lease, calledAt.plus(leaseForNext));
                } else if (giveUp(lease) && leaseForNext != null) {
                  note(Happening.HOLD_LIFTED, "has lifted the hold");
                }
              });
      running.lease = next;
      return next;
    }

    @Override
    public void failed(Lease lease, String error, Duration delay) {
      pause();
      call(
          "recording the failure of event " + lease.event().position(),
          () -> {
            store.leaseStore().failed(lease, error, delay);
            return true;
          },
          recorded -> Change.OTHER,
          recorded -> {
            if (giveUp(lease) && delay == null) {
              note(Happening.NEEDS_ATTENTION, "has used up its attempts");
            }
          });
    }

    private void extend(Lease lease, Instant until) {
      if (isCurrent(lease)) {
        leases.put(key(lease), new LiveLease(lease.token(), until));
      }
    }

    private boolean giveUp(Lease lease) {
      return isCurrent(lease) && leases.remove(key(lease)) != null;
    }
  }
}
