package io.github.ap3008.orka.demo;

import java.time.Instant;

/** One call of the handler, whether it succeeded or failed. */
public record HandlerRun(
    String customer,
    long sequenceNumber,
    String topic,
    int partition,
    long offset,
    String instanceId,
    Instant scheduledSendTime,
    Instant startTime,
    Instant finishTime,
    boolean succeeded) {}
