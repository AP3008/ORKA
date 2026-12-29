package io.github.ap3008.orka.core.internal;

/** One partition as one consumer group sees it. Progress and holds are filed under it. */
public record GroupPartition(String group, String topic, int partition) {}
