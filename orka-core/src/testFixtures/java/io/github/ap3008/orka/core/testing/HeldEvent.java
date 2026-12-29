package io.github.ap3008.orka.core.testing;

import io.github.ap3008.orka.core.internal.RawEvent;
import java.time.Instant;

/**
 * A held event as a store kept it.
 *
 * @param error what its last attempt threw, or null if it had none
 * @param heldAt when the store stored it
 */
@SuppressWarnings("ArrayRecordComponent")
public record HeldEvent(
    byte[] keyHash, RawEvent event, int attempts, String error, Instant heldAt) {}
