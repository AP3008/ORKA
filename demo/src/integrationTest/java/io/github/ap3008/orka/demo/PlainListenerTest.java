package io.github.ap3008.orka.demo;

import static java.util.stream.Collectors.toSet;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.annotation.DirtiesContext.ClassMode;

@SpringBootTest
@Import(Containers.class)
@DirtiesContext(classMode = ClassMode.AFTER_EACH_TEST_METHOD)
class PlainListenerTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(60);

  @Autowired private TrafficGenerator generator;
  @Autowired private Failures failures;
  @Autowired private RunLog runLog;
  @Autowired private JdbcTemplate jdbc;

  @Test
  void handlesEveryEventOnce() throws Exception {
    generator.send(new Traffic(50, 500, Duration.ofSeconds(2), 1));

    await().atMost(TIMEOUT).until(() -> runLog.runs().size() >= 1_000);
    var runs = runLog.runs();
    assertEquals(1_000, ledgerRows());
    assertEquals(1_000, runs.size());
    assertTrue(runs.stream().allMatch(HandlerRun::succeeded));
    assertEquals(50, runs.stream().map(HandlerRun::customer).distinct().count());
    assertEquals(Set.of(0, 1, 2), runs.stream().map(HandlerRun::partition).collect(toSet()));
  }

  @Test
  void repeatedEventChangesNothing() {
    sendAndAwaitRun();
    sendAndAwaitRun();

    assertEquals(List.of(true, true), runLog.runs().stream().map(HandlerRun::succeeded).toList());
    assertEquals(1, ledgerRows());
  }

  @Test
  void onlyTheChosenCustomerFailsAndThenRecovers() throws Exception {
    sendAndAwaitRun();
    var traffic = new Traffic(10, 20, Duration.ofSeconds(5), 1);
    var recovery = Instant.now().plusSeconds(3);
    failures.add("customer-1", Instant.now(), recovery, Duration.ZERO);

    generator.send(traffic);

    var others = traffic.events().stream().filter(e -> !e.customer().equals("customer-1")).count();
    await()
        .atMost(TIMEOUT)
        .until(() ->
            runLog.runs().stream().filter(run -> isOther(run) && run.succeeded()).count() == others
                && runLog.runs().stream()
                    .anyMatch(run ->
                        run.customer().equals("customer-1")
                            && run.succeeded()
                            && !run.startTime().isBefore(recovery)));
    var failedCustomers =
        runLog.runs().stream()
            .filter(run -> !run.succeeded())
            .map(HandlerRun::customer)
            .collect(toSet());
    assertEquals(Set.of("customer-1"), failedCustomers);
  }

  private static boolean isOther(HandlerRun run) {
    return !run.customer().equals("customer-1") && !run.customer().equals("priya");
  }

  private void sendAndAwaitRun() {
    var event = new PaymentEvent(new UUID(0, 1), "priya", BigDecimal.TEN, 1);
    var runsBefore = runLog.runs().size();
    generator.send(event, Instant.now()).join();
    await().atMost(TIMEOUT).until(() -> runLog.runs().size() > runsBefore);
  }

  private int ledgerRows() {
    return jdbc.queryForObject("select count(*) from ledger", Integer.class);
  }
}
