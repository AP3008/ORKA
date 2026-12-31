package io.github.ap3008.orka.spring.internal;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.PartitionLostException;
import io.github.ap3008.orka.core.internal.PartitionOwner;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.core.internal.RetrySettings;
import io.github.ap3008.orka.core.internal.UnreadableEventException;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import org.apache.commons.logging.LogFactory;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.Utils;
import org.jspecify.annotations.Nullable;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.listener.AcknowledgingConsumerAwareMessageListener;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.listener.adapter.AbstractDelegatingMessageListenerAdapter;
import org.springframework.kafka.support.Acknowledgment;

/**
 * Sits between the container and the application's listener, and lets a {@link PartitionOwner}
 * decide what happens to each event.
 *
 * <p>One instance can serve several consumer threads. Each thread keeps its own owners, because a
 * thread that was slow to notice that it lost a partition may still use it while another thread of
 * the same listener already has it.
 *
 * <p>The container also tells this class when partitions come and go, apart from the application's
 * own rebalance listener.
 */
final class OrderedRetryListener<K, V>
    extends AbstractDelegatingMessageListenerAdapter<
        AcknowledgingConsumerAwareMessageListener<K, V>>
    implements AcknowledgingConsumerAwareMessageListener<K, V> {

  private static final LogAccessor LOG =
      new LogAccessor(LogFactory.getLog(OrderedRetryListener.class));

  private static final PartitionOwner.Listener LOGGING =
      new PartitionOwner.Listener() {
        @Override
        public void almostFull(GroupPartition partition, int heldEvents) {
          LOG.warn(() ->
              "ORKA holds %d events on %s, at least 80%% of the partition limit."
                  .formatted(heldEvents, partition));
        }

        @Override
        public void replayStarted(GroupPartition partition, long from, long until) {
          LOG.info(() ->
              "ORKA started the replay of %s from position %d up to position %d."
                  .formatted(partition, from, until));
        }

        @Override
        public void replayEnded(GroupPartition partition, long position) {
          LOG.info(
              () -> "ORKA ended the replay of %s at position %d.".formatted(partition, position));
        }
      };

  private static final class Assignment {
    final PartitionOwner owner;
    long lastPosition;

    Assignment(PartitionOwner owner) {
      this.owner = owner;
    }
  }

  final FallbackErrorHandler fallback = new FallbackErrorHandler();
  private final HoldStore store;
  private final String group;
  private final RetrySettings retries;
  private final ThreadLocal<Map<TopicPartition, Assignment>> owners =
      ThreadLocal.withInitial(HashMap::new);

  private OrderedRetryListener(
      AcknowledgingConsumerAwareMessageListener<K, V> delegate,
      HoldStore store,
      String group,
      RetrySettings retries) {
    super(delegate);
    this.store = store;
    this.group = group;
    this.retries = retries;
  }

  /**
   * Wraps the container's listener and marks its consumer properties for {@link
   * ConsumerFactoryDecorator} with the name of its method. The properties are copied first, because
   * containers may share them.
   *
   * <p>Also replaces the container's error handler, because any other could skip an event.
   *
   * @return the container's new listener
   */
  @SuppressWarnings("unchecked")
  static <K, V> OrderedRetryListener<K, V> wrap(
      AbstractMessageListenerContainer<K, V> container,
      String method,
      HoldStore store,
      RetrySettings retries) {
    var settings = container.getContainerProperties();
    var listener =
        new OrderedRetryListener<>(
            (AcknowledgingConsumerAwareMessageListener<K, V>)
                Objects.requireNonNull(settings.getMessageListener()),
            store,
            Objects.requireNonNull(container.getGroupId()),
            retries);
    container.setupMessageListener(listener);
    var consumerProperties = (Properties) settings.getKafkaConsumerProperties().clone();
    consumerProperties.setProperty(ConsumerFactoryDecorator.MARKER, method);
    settings.setKafkaConsumerProperties(consumerProperties);
    var replaced = container.getCommonErrorHandler();
    if (replaced != null) {
      LOG.warn(() ->
          "ORKA replaces the error handler %s for @OrderedRetry on %s, because it could skip an event."
              .formatted(replaced.getClass().getName(), method));
    }
    container.setCommonErrorHandler(listener.fallback);
    return listener;
  }

  @Override
  public void onMessage(
      ConsumerRecord<K, V> record,
      @Nullable Acknowledgment acknowledgment,
      @Nullable Consumer<?, ?> consumer) {
    var parts = RawPartsHeader.take(record);
    if (parts == null) {
      throw new IllegalStateException(
          "The raw parts of the event are missing. A RecordInterceptor must return the record it was"
              + " given, or one with all of its headers.");
    }

    var partition = new TopicPartition(record.topic(), record.partition());
    var assignments = owners.get();
    var assignment = assignments.get(partition);
    if (assignment == null || record.offset() < assignment.lastPosition) {
      assignments.remove(partition);
      assignment =
          new Assignment(takeOver(partition, record.offset(), Objects.requireNonNull(consumer)));
      assignments.put(partition, assignment);
    }
    assignment.lastPosition = record.offset();
    try {
      assignment.owner.arrived(rawEvent(record, parts), () -> callHandler(record, parts));
      fallback.finished(partition);
    } catch (PartitionLostException e) {
      assignments.remove(partition);
      throw e;
    }
  }

  /**
   * Kafka normally delivers from the saved progress. The first event can be later if the topic is
   * compacted, and earlier if the application moved the consumer back. Without saved progress, the
   * first event is where Kafka starts.
   */
  private PartitionOwner takeOver(TopicPartition partition, long first, Consumer<?, ?> consumer) {
    return PartitionOwner.takeOver(
        store,
        new GroupPartition(group, partition.topic(), partition.partition()),
        () -> savedProgress(partition, first, consumer),
        position -> saveProgress(partition, position, consumer),
        retries,
        LOGGING);
  }

  /**
   * An event before the saved progress was fetched by an instance that has lost the partition
   * since, or the application moved the consumer back. Saving its position tells the two apart:
   * Kafka refuses it from the first one, which must not start a replay or end one (ADR 0009). The
   * same goes for an event of a group without saved progress.
   */
  private static long savedProgress(TopicPartition partition, long first, Consumer<?, ?> consumer) {
    var saved = consumer.committed(Set.of(partition)).get(partition);
    if (saved != null && saved.offset() <= first) {
      return saved.offset();
    }
    saveProgress(partition, first, consumer);
    return first;
  }

  private static void saveProgress(
      TopicPartition partition, long position, Consumer<?, ?> consumer) {
    consumer.commitSync(Map.of(partition, new OffsetAndMetadata(position)));
  }

  /** Runs the handler for a held event, on the thread of a worker. */
  void retry(ConsumerRecord<K, V> record) throws Exception {
    callHandler(record, Objects.requireNonNull(RawPartsHeader.take(record)));
  }

  /**
   * Throws what the handler threw, without the exceptions that Spring wraps around it. The handler
   * never gets the consumer, not even among the headers, because a worker has none to give.
   *
   * @throws UnreadableEventException if the event could not be given to the handler (ADR 0006)
   */
  private void callHandler(ConsumerRecord<K, V> record, RawPartsHeader parts) throws Exception {
    try {
      invoke(record, parts);
    } catch (Exception failure) {
      LOG.debug(failure, "ORKA could not handle the event");
      throw failure;
    }
  }

  private void invoke(ConsumerRecord<K, V> record, RawPartsHeader parts) throws Exception {
    failIfUnreadable(parts.rawKey);
    failIfUnreadable(parts.rawValue);
    try {
      delegate.onMessage(record, null, null);
    } catch (RuntimeException e) {
      Exception failure = e;
      while (failure instanceof ListenerExecutionFailedException
          && failure.getCause() instanceof Exception cause) {
        failure = cause;
      }
      throw ConversionFailure.isBeforeHandler(failure) ? unreadable(failure) : failure;
    }
  }

  private static void failIfUnreadable(RawPartsHeader.@Nullable Part part)
      throws UnreadableEventException {
    if (part != null && part.error() != null) {
      throw unreadable(part.error());
    }
  }

  /** Keeps the root cause, because Spring's own message often says only that something failed. */
  private static UnreadableEventException unreadable(Exception failure) {
    return new UnreadableEventException(NestedExceptionUtils.getMostSpecificCause(failure));
  }

  /**
   * NullAway can't see that the key and value may be null, because javac leaves the annotations out
   * of a record's compact constructor.
   */
  @SuppressWarnings("NullAway")
  private static RawEvent rawEvent(ConsumerRecord<?, ?> record, RawPartsHeader parts) {
    return new RawEvent(
        record.offset(),
        record.timestamp(),
        record.timestampType().name,
        record.leaderEpoch().orElse(null),
        bytes(parts.rawKey),
        bytes(parts.rawValue),
        parts.headers.stream()
            .map(header -> new RawEvent.Header(header.key(), header.value()))
            .toList());
  }

  private static byte @Nullable [] bytes(RawPartsHeader.@Nullable Part part) {
    return part == null ? null : Utils.toArray(part.bytes());
  }

  /** Called for revoked and for lost partitions. */
  @Override
  public void onPartitionsRevoked(@Nullable Collection<TopicPartition> partitions) {
    super.onPartitionsRevoked(partitions);
    if (partitions != null) {
      forget(partitions);
    }
  }

  /**
   * Drops the state once more, because {@link #onPartitionsRevoked} is not called if the
   * application's own rebalance listener throws.
   */
  @Override
  public void onPartitionsAssigned(
      Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
    forget(assignments.keySet());
    super.onPartitionsAssigned(assignments, callback);
  }

  private void forget(Collection<TopicPartition> partitions) {
    owners.get().keySet().removeAll(partitions);
    fallback.clearThreadStateFor(partitions);
  }
}
