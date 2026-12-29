package io.github.ap3008.orka.core.internal;

/**
 * Another owner has taken over the partition, so nothing was stored. This owner must stop: the new
 * one gets the event.
 */
public final class PartitionLostException extends RuntimeException {

  private static final long serialVersionUID = 1L;

  public PartitionLostException(GroupPartition partition) {
    super("Another owner has taken over " + partition);
  }
}
