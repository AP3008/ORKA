package io.github.ap3008.orka.spring.internal;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.store.postgres.internal.PostgresHoldStore;
import org.apache.commons.logging.LogFactory;
import org.springframework.core.log.LogAccessor;

/** Reports failures even when the application has no registry. */
class OrkaMetrics implements PostgresHoldStore.Observer {
  private static final LogAccessor LOG = new LogAccessor(LogFactory.getLog(OrkaMetrics.class));

  void register(String group, String topic, int limit, PostgresHoldStore store) {}

  void fallback(String group, String topic, boolean stopped) {}

  @Override
  public void started(
      GroupPartition partition, long offset, String exceptionClass, boolean attention) {
    String message =
        "ORKA held the event at offset %d of %s because of %s."
            .formatted(offset, partition, exceptionClass);
    if (attention) {
      LOG.warn(message + " Its key needs attention.");
    } else {
      LOG.info(message);
    }
  }

  @Override
  public void failed(
      GroupPartition partition, long offset, String exceptionClass, boolean attention) {
    if (attention) {
      LOG.warn(() ->
          "ORKA's retry at offset %d of %s failed because of %s. Its key needs attention."
              .formatted(offset, partition, exceptionClass));
    } else {
      LOG.debug(() ->
          "ORKA's retry at offset %d of %s failed because of %s."
              .formatted(offset, partition, exceptionClass));
    }
  }
}
