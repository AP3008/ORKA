package io.github.ap3008.orka.core.testing;

import io.github.ap3008.orka.core.internal.RawEvent;

/**
 * A held event as a store kept it.
 *
 * @param error what its last attempt threw, or null if it had none
 */
@SuppressWarnings("ArrayRecordComponent")
public record HeldEvent(byte[] keyHash, RawEvent event, int attempts, String error) {}
