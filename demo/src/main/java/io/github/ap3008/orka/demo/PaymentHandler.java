package io.github.ap3008.orka.demo;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.time.Instant;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/** Writes one ledger row per event and logs every run. The listener of each setup calls it. */
@Component
class PaymentHandler {

  private final JdbcTemplate jdbc;
  private final Failures failures;
  private final RunLog runLog;
  private final String instanceId;

  PaymentHandler(
      JdbcTemplate jdbc,
      Failures failures,
      RunLog runLog,
      @Value("${demo.instance-id}") String instanceId) {
    this.jdbc = jdbc;
    this.failures = failures;
    this.runLog = runLog;
    this.instanceId = instanceId;
  }

  void handle(ConsumerRecord<String, PaymentEvent> record) throws InterruptedException {
    var startTime = Instant.now();
    var event = record.value();
    var succeeded = false;
    try {
      failures.failIfChosen(event.customer(), startTime);
      jdbc.update(
          """
          insert into ledger (event_id, customer, amount, sequence_number)
          values (?, ?, ?, ?)
          on conflict (event_id) do nothing
          """,
          event.eventId(),
          event.customer(),
          event.amount(),
          event.sequenceNumber());
      succeeded = true;
    } finally {
      var scheduled = record.headers().lastHeader(TrafficGenerator.SCHEDULED_SEND_TIME).value();
      runLog.add(
          new HandlerRun(
              event.customer(),
              event.sequenceNumber(),
              record.topic(),
              record.partition(),
              record.offset(),
              instanceId,
              Instant.parse(new String(scheduled, UTF_8)),
              startTime,
              Instant.now(),
              succeeded));
    }
  }
}
