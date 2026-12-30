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
 * <p>It keeps one bit per event instead of the event, because millions of objects in the measured
 * process would cause garbage collection pauses that are measured too.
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
    long failedRuns;
    final Histogram delays = new Histogram(DIGITS);

    Counts counts() {
      return new Counts(sent, handled, sent - handled, repeats, failedRuns);
    }

    Group group() {
      return new Group(counts(), Delays.of(delays));
    }
  }

  private final Set<String> failingCustomers;
  private final Map<String, BitSet> handled = new HashMap<>();
  private final Histogram generatorBehind = new Histogram(DIGITS);
  private final Tally warmUp = new Tally();
  private final Tally healthy = new Tally();
  private final Tally failing = new Tally();
  private Instant measuredFrom = Instant.MAX;
  private long failedSends;

  Measurement(Set<String> failingCustomers) {
    this.failingCustomers = failingCustomers;
  }

  /** Ends the warm-up at this time. Call it before the first event is sent. */
  synchronized void measureFrom(Instant start) {
    measuredFrom = start;
  }

  /** Notes an event that is about to be sent. */
  synchronized void sent(PaymentEvent event, Instant scheduled, Instant now) {
    tally(event.customer(), scheduled).sent++;
    if (!scheduled.isBefore(measuredFrom)) {
      generatorBehind.recordValue(micros(scheduled, now));
    }
  }

  synchronized void sendFailed() {
    failedSends++;
  }

  @Override
  protected synchronized void add(HandlerRun run) {
    var tally = tally(run.customer(), run.scheduledSendTime());
    if (!run.succeeded()) {
      tally.failedRuns++;
      return;
    }
    var numbers = handled.computeIfAbsent(run.customer(), customer -> new BitSet());
    var number = Math.toIntExact(run.sequenceNumber());
    if (numbers.get(number)) {
      tally.repeats++;
      return;
    }
    numbers.set(number);
    tally.handled++;
    tally.delays.recordValue(micros(run.scheduledSendTime(), run.finishTime()));
  }

  /** How many events, also of the warm-up, have no successful run yet. */
  synchronized long unfinished() {
    return warmUp.counts().unfinished()
        + healthy.counts().unfinished()
        + failing.counts().unfinished();
  }

  synchronized Outcome outcome(boolean gaveUp) {
    return new Outcome(
        Delays.of(generatorBehind),
        failedSends,
        gaveUp,
        warmUp.counts(),
        healthy.group(),
        failing.group());
  }

  private Tally tally(String customer, Instant scheduled) {
    if (scheduled.isBefore(measuredFrom)) {
      return warmUp;
    }
    return failingCustomers.contains(customer) ? failing : healthy;
  }

  private static long micros(Instant from, Instant to) {
    return Math.max(0, Duration.between(from, to).toNanos() / 1_000);
  }
}
