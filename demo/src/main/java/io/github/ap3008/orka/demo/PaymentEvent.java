package io.github.ap3008.orka.demo;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * One payment of one customer.
 *
 * @param sequenceNumber counts up from 1 for each customer
 */
public record PaymentEvent(UUID eventId, String customer, BigDecimal amount, long sequenceNumber) {}
