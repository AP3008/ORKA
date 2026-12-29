package io.github.ap3008.orka.spring.internal;

import java.util.Map;
import java.util.Objects;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * The fallback: offers the same event again every second until it is handled or held, whatever the
 * exception. Later events of its partition wait, and those of other partitions on the same consumer
 * thread may have to wait too. Spring's own handler skips an event after 10 failures, and drops six
 * exception types without a retry.
 *
 * <p>It seeks, so that Kafka delivers the event as a new record object, because {@link
 * OrderedRetryListener} takes the raw parts off the old one. It waits on the consumer thread, in
 * short steps that end when the container stops.
 */
final class FallbackErrorHandler extends DefaultErrorHandler {

  private static final long INTERVAL_MILLIS = 1000;

  FallbackErrorHandler() {
    super(new FixedBackOff(INTERVAL_MILLIS, FixedBackOff.UNLIMITED_ATTEMPTS));
    setClassifications(Map.of(), true);
    setResetStateOnExceptionChange(false);
    setRetryListeners((record, thrown, attempt) -> {
      var failure = Objects.requireNonNull(thrown);
      if (attempt == 1) {
        logger.warn(() ->
            "ORKA could not finish the event at position %d of %s-%d, because of a %s. It offers the event again every second. Until then, later events of its partition wait, and those of other partitions on this consumer thread may have to wait too. The whole exception is logged at DEBUG, because it may contain customer data."
                .formatted(record.offset(), record.topic(), record.partition(), rootOf(failure)));
      }
      logger.debug(failure, "Attempt " + attempt + " failed");
    });
  }

  private static String rootOf(Exception failure) {
    return NestedExceptionUtils.getMostSpecificCause(failure).getClass().getName();
  }
}
