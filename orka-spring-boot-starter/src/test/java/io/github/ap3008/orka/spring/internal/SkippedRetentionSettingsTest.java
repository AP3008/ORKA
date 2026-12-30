package io.github.ap3008.orka.spring.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.OperatorStore;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.core.testing.InMemoryHoldStore;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

/** When the clean-up runs and what it wipes. The clock is a fake one, and so is the thread. */
@ExtendWith(OutputCaptureExtension.class)
class SkippedRetentionSettingsTest {

  private static final Duration WEEK = Duration.ofDays(7);
  private static final GroupPartition PARTITION = new GroupPartition("orders", "payments", 0);

  private Instant now = Instant.parse("2026-12-30T00:00:00Z");
  private final ScheduledExecutorService thread = mock();
  private final InMemoryHoldStore store = new InMemoryHoldStore(() -> now);
  private final long epoch = store.raiseEpoch(PARTITION);
  private Runnable task;
  private Instant nextRun;
  private Duration pause;

  @BeforeEach
  void useTheFakeClock() {
    when(thread.scheduleWithFixedDelay(any(), anyLong(), anyLong(), any()))
        .then(call -> {
          TimeUnit unit = call.getArgument(3);
          task = call.getArgument(0);
          nextRun = now.plus(Duration.of(call.getArgument(1), unit.toChronoUnit()));
          pause = Duration.of(call.getArgument(2), unit.toChronoUnit());
          return null;
        });
  }

  @Test
  void wipesAnEventSkipped8DaysAgoAndNotOneSkipped6DaysAgo() {
    skip(1);
    pass(Duration.ofDays(2));
    skip(2);
    pass(Duration.ofDays(6));

    new SkippedCleanUp(store, WEEK, thread);
    pass(Duration.ZERO);

    assertThat(isWiped(1)).isTrue();
    assertThat(isWiped(2)).isFalse();
  }

  @Test
  void runsAtTheStartAndThenOnceAnHour() {
    OperatorStore counted = mock();
    new SkippedCleanUp(counted, WEEK, thread);

    pass(Duration.ZERO);
    verify(counted).wipeSkipped(WEEK);
    pass(Duration.ofMinutes(59));
    verify(counted).wipeSkipped(WEEK);
    pass(Duration.ofMinutes(1));
    verify(counted, times(2)).wipeSkipped(WEEK);
    pass(Duration.ofHours(22));
    verify(counted, times(24)).wipeSkipped(WEEK);
  }

  @Test
  void goesOnAfterAnOutageAndLogsNoData(CapturedOutput output) {
    OperatorStore failing = mock();
    doThrow(new IllegalStateException("sam's data", new SQLException("sam's data")))
        .doNothing()
        .when(failing)
        .wipeSkipped(any());
    new SkippedCleanUp(failing, WEEK, thread);

    pass(Duration.ofHours(1));

    verify(failing, times(2)).wipeSkipped(WEEK);
    assertThat(output)
        .containsOnlyOnce("ORKA can't wipe")
        .contains("java.sql.SQLException")
        .doesNotContain("sam's data");
  }

  /** The database may answer only after the app has stopped, or never. */
  @Test
  @Timeout(30)
  void stoppingWaitsForNothingAndIsNoFailure(CapturedOutput output) throws Exception {
    var wiping = new CountDownLatch(1);
    var answer = new CountDownLatch(1);
    OperatorStore slow = mock();
    doAnswer(
            call -> {
              wiping.countDown();
              while (answer.getCount() > 0) {
                Thread.onSpinWait();
              }
              throw new IllegalStateException("closed");
            })
        .when(slow)
        .wipeSkipped(any());
    var executor = Executors.newSingleThreadScheduledExecutor();
    var cleanUp = new SkippedCleanUp(slow, WEEK, executor);
    wiping.await();

    cleanUp.stop();
    assertThat(executor.isTerminated()).isFalse();
    answer.countDown();

    assertThat(executor.awaitTermination(20, TimeUnit.SECONDS)).isTrue();
    assertThat(output).doesNotContain("ORKA can't wipe");
  }

  private void skip(long position) {
    var key = new byte[] {(byte) position};
    store.hold(
        PARTITION,
        epoch,
        key,
        new RawEvent(position, 0, "CreateTime", null, key, key, List.of()),
        "boom",
        null);
    store.skip(PARTITION, key, position, "Ada", "bad data");
  }

  private boolean isWiped(long position) {
    return store.skippedEvent(PARTITION, position).orElseThrow().contents() == null;
  }

  private void pass(Duration duration) {
    var end = now.plus(duration);
    while (task != null && !nextRun.isAfter(end)) {
      now = nextRun;
      task.run();
      nextRun = now.plus(pause);
    }
    now = end;
  }
}
