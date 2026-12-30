package io.github.ap3008.orka.core.testing;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.LeaseStore;
import io.github.ap3008.orka.core.internal.OperatorStore;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Set;

/** The store that one {@link RandomRun} uses, and what the run needs to know about it. */
public interface RandomRunStore {

  /** A partition that no other run uses. */
  GroupPartition partition();

  HoldStore holdStore();

  LeaseStore leaseStore();

  OperatorStore operatorStore();

  /** The hashes of all keys on hold. */
  Set<ByteBuffer> holds();

  /** Those of the holds that no worker will retry. */
  Set<ByteBuffer> holdsThatNeedAttention();

  List<HeldEvent> heldEvents();

  /** Whether a transaction can commit after its caller gave up on it. */
  default boolean canCommitLate() {
    return false;
  }

  /** Keeps the next transaction open when it should commit. Its caller gets the result anyway. */
  default void keepNextTransactionOpen() {
    throw new UnsupportedOperationException();
  }

  /** Whether a call failed because it needed the locks of the open transaction. */
  default boolean isLockTimeout(RuntimeException failure) {
    return false;
  }

  /** Commits the transaction that was kept open. Does nothing if it was rolled back instead. */
  default void commitLate() {
    throw new UnsupportedOperationException();
  }
}
