package io.github.ap3008.orka.demo;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.github.ap3008.orka.core.testing.OrderChecker;
import io.github.ap3008.orka.core.testing.OrderChecker.Event;
import io.github.ap3008.orka.core.testing.OrderChecker.Report;
import io.github.ap3008.orka.core.testing.OrderChecker.Run;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.annotation.DirtiesContext.ClassMode;

/**
 * Sends Sam's deposit, Priya's deposit and Sam's withdrawal through one partition and checks the
 * order. The tests that use it differ only in the setup and the failure.
 */
@SpringBootTest(properties = "demo.partitions=1")
@Import(Containers.class)
@DirtiesContext(classMode = ClassMode.AFTER_EACH_TEST_METHOD)
abstract class OnePartitionTraffic {

  static final PaymentEvent SAM_DEPOSIT = payment(1, "sam", 100, 1);
  static final PaymentEvent PRIYA_DEPOSIT = payment(2, "priya", 20, 1);
  static final PaymentEvent SAM_WITHDRAWAL = payment(3, "sam", -50, 2);

  private static final List<PaymentEvent> EVENTS =
      List.of(SAM_DEPOSIT, PRIYA_DEPOSIT, SAM_WITHDRAWAL);
  private static final Duration TIMEOUT = Duration.ofSeconds(60);

  @Autowired private TrafficGenerator generator;
  @Autowired private Failures failures;
  @Autowired private RunLog runLog;
  @Autowired private JdbcTemplate jdbc;
  @Autowired private KafkaListenerEndpointRegistry listeners;

  /**
   * Sends the traffic, waits until every event has succeeded and checks the order.
   *
   * @param failure how long Sam's events fail, zero for never
   * @param arrivalDelay how long after Sam's deposit the other two events are sent, zero for at
   *     once
   */
  Report sendAndCheck(Duration failure, Duration arrivalDelay) {
    await()
        .atMost(TIMEOUT)
        .until(() ->
            listeners.getListenerContainers().stream()
                .noneMatch(container -> container.getAssignedPartitions().isEmpty()));

    var start = Instant.now();
    failures.add("sam", start, start.plus(failure), Duration.ZERO);
    send(SAM_DEPOSIT);
    await().atMost(TIMEOUT).until(() -> !Instant.now().isBefore(start.plus(arrivalDelay)));
    send(PRIYA_DEPOSIT);
    send(SAM_WITHDRAWAL);

    await()
        .atMost(TIMEOUT)
        .until(() ->
            history().stream().filter(Run::succeeded).map(Run::event).distinct().count()
                == EVENTS.size());
    assertEquals(EVENTS.size(), jdbc.queryForObject("select count(*) from ledger", Integer.class));

    var arrivals = EVENTS.stream().map(e -> new Event(e.customer(), e.sequenceNumber())).toList();
    return OrderChecker.check(arrivals, history(), Map.of(), Set.of());
  }

  /** Returns the runs of one event, in the order they finished. */
  List<HandlerRun> runsOf(PaymentEvent event) {
    return runLog.runs().stream()
        .filter(run ->
            run.customer().equals(event.customer())
                && run.sequenceNumber() == event.sequenceNumber())
        .toList();
  }

  /** ORKA creates its tables only for an app that uses it. */
  boolean usesOrka() {
    return jdbc.queryForObject("select to_regnamespace('orka') is not null", Boolean.class);
  }

  private List<Run> history() {
    return runLog.runs().stream()
        .map(run ->
            new Run(
                new Event(run.customer(), run.sequenceNumber()),
                run.startTime(),
                run.finishTime(),
                run.succeeded(),
                false))
        .toList();
  }

  private void send(PaymentEvent event) {
    generator.send(event, Instant.now()).join();
  }

  private static PaymentEvent payment(long id, String customer, long amount, long number) {
    return new PaymentEvent(new UUID(0, id), customer, BigDecimal.valueOf(amount), number);
  }
}
