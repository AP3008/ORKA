package io.github.ap3008.orka.core.internal;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;

/** A clock that moves only when a test or a waiting worker moves it, and runs what falls due. */
class FakeTiming implements Timing, InstantSource {

  private static final class Repeated {
    final Duration interval;
    final Runnable action;
    Instant next;

    Repeated(Duration interval, Runnable action, Instant next) {
      this.interval = interval;
      this.action = action;
      this.next = next;
    }
  }

  private final List<Repeated> repeating = new ArrayList<>();
  private Instant now = Instant.EPOCH;

  @Override
  public Instant instant() {
    return now;
  }

  @Override
  public Runnable every(Duration interval, Runnable action) {
    var repeated = new Repeated(interval, action, now.plus(interval));
    repeating.add(repeated);
    return () -> repeating.remove(repeated);
  }

  @Override
  public void sleep(Duration duration) {
    advance(duration);
  }

  void advance(Duration duration) {
    var end = now.plus(duration);
    while (true) {
      var due =
          repeating.stream()
              .filter(repeated -> !repeated.next.isAfter(end))
              .min((a, b) -> a.next.compareTo(b.next));
      if (due.isEmpty()) {
        now = end;
        return;
      }
      now = due.get().next;
      due.get().next = now.plus(due.get().interval);
      due.get().action.run();
    }
  }

  boolean isRepeating() {
    return !repeating.isEmpty();
  }
}
