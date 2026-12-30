package io.github.ap3008.orka.core.testing;

import java.time.Instant;

/**
 * A skipped event as a store kept it.
 *
 * @param contents the event as it was held, or null once all of it is wiped
 */
public record SkippedEvent(HeldEvent contents, String operator, String reason, Instant skippedAt) {}
