package io.github.ap3008.orka.benchmarks;

import io.github.ap3008.orka.demo.HandlerRun;
import io.github.ap3008.orka.demo.PaymentEvent;
import io.github.ap3008.orka.demo.RunLog;
import java.time.Duration;
import java.time.Instant;
import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import org.HdrHistogram.Histogram;

/**
 * Measures the delay of every event: from the time it was scheduled to be sent, to the end of its
 * first successful run. Whether an event belongs to the warm-up also depends on its scheduled time.
 *
 * <p>It keeps three bits per event instead of the event, because millions of objects in the
 * measured process would cause garbage collection pauses that are measured too.
 *
 * <p>An event is out of order if an earlier one of its customer succeeds after its own first run
 * started. If that first run ends later still, the customer's last success is enough to see it: all
 * first runs come from one partition, so no later event can have succeeded in the meantime.
 *
 * <p>Delays are read from the system clock. If that is set back during a run, a delay can't get
 * shorter than zero.
 */
final class Measurement extends RunLog {

  private static final int DIGITS = 3;

  private static final class Tally {
    long sent;
    long handled;
    long repeats;
    long outOfOrder;
    long failedRuns;
    final Histogram delays = new Histogram(DIGITS);

    Counts counts(boolean gaveUp) {
      var missing = sent - handled;
      return new Counts(
          sent,
          handled,
          gaveUp ? 0 : missing,
          gaveUp ? missing : 0,
          repeats,
          outOfOrder,
          failedRuns);
    }

    Group group(boolean gaveUp) {
      return new Group(counts(gaveUp), Delays.of(delays));
    }
  }

  /** What is known of one customer's events, by their sequence numbers. */
  private static final class Customer {
    final BitSet handled = new BitSet();
    final BitSet ran = new BitSet();
    final BitSet notOvertaken = new BitSet();
    long lastOfWarmUp;
    long lastHandled;
    Instant lastHandledAt = Instant.MIN;
  }

  private final Set<String> failingCustomers;
  private final Map<String, Customer> customers = new HashMap<>();
  private final Histogram generatorBehind = new Histogram(DIGITS);
  private final Tally warmUp = new Tally();
  private final Tally healthy = new Tally();
  private final Tally failing = new Tally();
  private Instant measuredFrom = Instant.MAX;
  private long failedSends;
  private final HoldSamples samples;
  private Backlog backlog;

  Measurement(Set<String> failingCustomers) {
    this(failingCustomers, null);
  }

  Measurement(Set<String> failingCustomers, HoldSamples samples) {
    this.samples = samples;
    this.failingCustomers = failingCustomers;
  }

  /** Ends the warm-up at this time. Call it before the first event is sent. */
  synchronized void measureFrom(Instant start) {
    measuredFrom = start;
  }

  /** Also measures the throughput. Call it before the listeners start. */
  synchronized void catchUpOn(Backlog waiting) {
    backlog = waiting;
  }

  /** Notes an event that is about to be sent. */
  synchronized void sent(PaymentEvent event, Instant scheduled, Instant now) {
    tally(event.customer(), scheduled).sent++;
    if (scheduled.isBefore(measuredFrom)) {
      customer(event.customer()).lastOfWarmUp = event.sequenceNumber();
    } else {
      generatorBehind.recordValue(micros(scheduled, now));
    }
  }

  synchronized void sendFailed() {
    failedSends++;
  }

  @Override
  protected synchronized void add(HandlerRun run) {
    var tally = tally(run.customer(), run.scheduledSendTime());
    var customer = customer(run.customer());
    var number = Math.toIntExact(run.sequenceNumber());
    if (!customer.ran.get(number)) {
      customer.ran.set(number);
      if (customer.lastHandled < number && run.startTime().isBefore(customer.lastHandledAt)) {
        tally.outOfOrder++;
      } else {
        customer.notOvertaken.set(number);
      }
    }
    if (!run.succeeded()) {
      tally.failedRuns++;
      return;
    }
    if (customer.handled.get(number)) {
      tally.repeats++;
      return;
    }
    if (samples != null) samples.handled(run.partition(), run.offset());
    if (backlog != null) backlog.handled(run.partition(), System.nanoTime());
    customer.handled.set(number);
    customer.lastHandled = number;
    customer.lastHandledAt = run.finishTime();
    tally.handled++;
    tally.delays.recordValue(micros(run.scheduledSendTime(), run.finishTime()));
    var ran = customer.notOvertaken;
    for (int i = ran.nextSetBit(number + 1); i >= 0; i = ran.nextSetBit(i + 1)) {
      ran.clear(i);
      (i <= customer.lastOfWarmUp ? warmUp : group(run.customer())).outOfOrder++;
    }
  }

  /** How many events, also of the warm-up, were sent or should have been. */
  synchronized long sent() {
    return warmUp.sent + healthy.sent + failing.sent;
  }

  /** How many events that aren't of the warm-up had a successful run. */
  synchronized long handled() {
    return healthy.handled + failing.handled;
  }

  /** How many events, also of the warm-up, have no successful run yet. */
  synchronized long unfinished() {
    return sent() - warmUp.handled - healthy.handled - failing.handled;
  }

  /**
   * @param gaveUp whether events without a successful run might still get one. If not, the setup
   *     dropped them.
   */
  synchronized Outcome outcome(boolean gaveUp) {
    return outcome(gaveUp, null, null);
  }

  synchronized Outcome outcome(boolean gaveUp, HoldSamples.Summary holds, Usage usage) {
    return new Outcome(
        Delays.of(generatorBehind),
        failedSends,
        gaveUp,
        warmUp.counts(gaveUp),
        healthy.group(gaveUp),
        failing.group(gaveUp),
        holds,
        usage,
        backlog == null ? null : backlog.summary());
  }

  private Tally tally(String customer, Instant scheduled) {
    if (scheduled.isBefore(measuredFrom)) {
      return warmUp;
    }
    return group(customer);
  }

  private Tally group(String customer) {
    return failingCustomers.contains(customer) ? failing : healthy;
  }

  private Customer customer(String name) {
    return customers.computeIfAbsent(name, unknown -> new Customer());
  }

  private static long micros(Instant from, Instant to) {
    return Math.max(0, Duration.between(from, to).toNanos() / 1_000);
  }
}
