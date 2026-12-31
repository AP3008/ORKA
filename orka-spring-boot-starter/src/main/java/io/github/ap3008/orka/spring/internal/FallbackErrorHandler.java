package io.github.ap3008.orka.spring.internal;

import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.core.NestedRuntimeException;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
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

  private final ThreadLocal<Set<TopicPartition>> stopped = ThreadLocal.withInitial(HashSet::new);

  private BiConsumer<String, Boolean> changes = (topic, stopped) -> {};

  void watch(BiConsumer<String, Boolean> changes) {
    this.changes = changes;
  }

  FallbackErrorHandler() {
    super(new FixedBackOff(INTERVAL_MILLIS, FixedBackOff.UNLIMITED_ATTEMPTS));
    setClassifications(Map.of(), true);
    setResetStateOnExceptionChange(false);
    setRetryListeners((record, thrown, attempt) -> {
      var failure = Objects.requireNonNull(thrown);
      if (stopped.get().add(new TopicPartition(record.topic(), record.partition()))) {
        changes.accept(record.topic(), true);
        logger.warn(() ->
            "ORKA could not finish the event at position %d of %s-%d, because of a %s. It waits one second before trying again. Until then, later events of its partition wait, and those of other partitions on this consumer thread may have to wait too. The whole exception is logged at DEBUG, because it may contain customer data."
                .formatted(record.offset(), record.topic(), record.partition(), rootOf(failure)));
      }
    });
  }

  /**
   * Spring logs its internal retry exception at INFO on every offer. Keep the failed delivery
   * signal so the container cannot commit past it, but log it only at DEBUG.
   */
  @Override
  public void handleRemaining(
      Exception failure,
      List<ConsumerRecord<?, ?>> records,
      Consumer<?, ?> consumer,
      MessageListenerContainer container) {
    try {
      super.handleRemaining(failure, records, consumer, container);
    } catch (NestedRuntimeException retry) {
      if (!Objects.equals(retry.getCause(), failure)) {
        throw retry;
      }
      throw new KafkaException("ORKA will retry the event", KafkaException.Level.DEBUG, failure);
    }
  }

  void finished(TopicPartition partition) {
    if (stopped.get().remove(partition)) {
      changes.accept(partition.topic(), false);
      logger.info(() -> "ORKA fallback ended for " + partition);
    }
  }

  @Override
  public void clearThreadStateFor(Collection<TopicPartition> partitions) {
    partitions.forEach(this::finished);
    super.clearThreadStateFor(partitions);
  }

  @Override
  public void clearThreadState() {
    clearThreadStateFor(Set.copyOf(stopped.get()));
    stopped.remove();
    super.clearThreadState();
  }

  private static String rootOf(Exception failure) {
    return NestedExceptionUtils.getMostSpecificCause(failure).getClass().getName();
  }
}
