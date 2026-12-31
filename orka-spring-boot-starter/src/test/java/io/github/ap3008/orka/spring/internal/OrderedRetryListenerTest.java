package io.github.ap3008.orka.spring.internal;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import io.github.ap3008.orka.core.internal.FallbackException;
import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.core.internal.RetrySettings;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.AcknowledgingConsumerAwareMessageListener;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.kafka.listener.ContainerProperties;

class OrderedRetryListenerTest {

  private static final TopicPartition PARTITION = new TopicPartition("payments", 0);
  static final RetrySettings RETRIES =
      new RetrySettings(Duration.ofSeconds(1), Duration.ofSeconds(60), 100, 10_000);

  private final AtomicInteger handled = new AtomicInteger();
  private final Consumer<?, ?> consumer = mock();
  private final HoldStore store = mock();
  private final AcknowledgingConsumerAwareMessageListener<Long, Long> listener = wrappedListener();

  @BeforeEach
  void nothingIsHeld() {
    when(store.raiseEpoch(any())).thenReturn(1L);
    when(store.takeOver(any(), anyLong(), anyLong()))
        .thenReturn(new HoldStore.Takeover(List.of(), Set.of(), 0, null, null));
  }

  /**
   * G1 and ADR 0006, also for the first event of a partition. The raw bytes of a key that can't be
   * read are still the key.
   */
  @Test
  void holdsAnUnreadableKeyAndValueForAttention() {
    var record = new ConsumerRecord<Long, Long>("payments", 0, 0, null, null);
    var key = new RawBytesDeserializer<>(new LongDeserializer(), true);
    var value = new RawBytesDeserializer<>(new LongDeserializer(), false);
    key.deserialize("payments", record.headers(), ByteBuffer.wrap(new byte[] {1}));
    value.deserialize("payments", record.headers(), ByteBuffer.wrap(new byte[] {2}));

    listener.onMessage(record, null, consumer);

    var held = ArgumentCaptor.forClass(RawEvent.class);
    verify(store).hold(any(), anyLong(), any(), held.capture(), anyString(), isNull());
    assertArrayEquals(new byte[] {1}, held.getValue().key());
    assertArrayEquals(new byte[] {2}, held.getValue().value());
    assertEquals(0, handled.get());
  }

  /**
   * G5: skipping and detecting replays both depend on the position (ADR 0009). It is the saved
   * progress on a compacted topic, and the first event if nothing is saved or the application moved
   * the consumer back. It is read only once no earlier owner can store events any more.
   */
  @ParameterizedTest
  @CsvSource({"100, 100, 100", "100, 105, 100", "100, 50, 50", ", 7, 7"})
  void takesOverFromWhereKafkaDelivers(@Nullable Long saved, long first, long expected) {
    when(consumer.committed(Set.of(PARTITION)))
        .thenReturn(
            Collections.singletonMap(
                PARTITION, saved == null ? null : new OffsetAndMetadata(saved)));

    deliver(first);

    var partition = new GroupPartition("group", "payments", 0);
    var inOrder = inOrder(store, consumer);
    inOrder.verify(store).raiseEpoch(partition);
    inOrder.verify(consumer).committed(Set.of(PARTITION));
    inOrder.verify(store).takeOver(partition, 1, expected);
  }

  /**
   * G4, G5: an instance fetched event 5, froze and lost the partition. Its old position must not
   * look like a replay, which nobody would end (ADR 0009).
   */
  @ParameterizedTest
  @NullSource
  @ValueSource(longs = 10)
  void doesNotTakeOverFromAnEventThatKafkaRefusesToSave(@Nullable Long saved) {
    when(consumer.committed(Set.of(PARTITION)))
        .thenReturn(
            Collections.singletonMap(
                PARTITION, saved == null ? null : new OffsetAndMetadata(saved)));
    doThrow(new CommitFailedException())
        .when(consumer)
        .commitSync(Map.of(PARTITION, new OffsetAndMetadata(5)));

    assertThrows(FallbackException.class, () -> deliver(5));

    verify(store, never()).takeOver(any(), anyLong(), anyLong());
    assertEquals(0, handled.get());
  }

  /** G2: a thread that hasn't noticed that it lost its partition may still use its own owner. */
  @Test
  void threadsNeverShareAnOwner() throws Exception {
    deliver(0);
    var otherThread = new Thread(() -> deliver(0));
    otherThread.start();
    otherThread.join();
    deliver(1);

    verify(store, times(2)).takeOver(any(), anyLong(), anyLong());
  }

  /** G2: the application's rebalance listener can throw, and then only one of the two is called. */
  @Test
  void takesOverAgainAfterEitherHalfOfARebalance() {
    deliver(0);
    seekAware().onPartitionsRevoked(List.of(PARTITION));
    deliver(1);
    seekAware().onPartitionsAssigned(Map.of(PARTITION, 2L), null);
    deliver(2);

    verify(store, times(3)).takeOver(any(), anyLong(), anyLong());
  }

  /** G5: the fallback offers the failed position again. Only a lower one starts a replay. */
  @Test
  void takesOverOnlyForALowerPositionDuringFallback() {
    when(store.takeOver(any(), anyLong(), anyLong()))
        .thenReturn(new HoldStore.Takeover(List.of(), Set.of(), 0, 10L, null));
    doThrow(new IllegalStateException()).when(store).endReplay(any(), anyLong());

    deliver(5);
    assertThrows(FallbackException.class, () -> deliver(10));
    assertThrows(FallbackException.class, () -> deliver(10));
    verify(store).raiseEpoch(any());

    deliver(9);
    verify(store, times(2)).raiseEpoch(any());
  }

  /** G1: after a failed takeover, even the old position needs a fresh owner. */
  @Test
  void neverReusesAnOwnerAfterAFailedTakeover() {
    when(store.raiseEpoch(any()))
        .thenReturn(1L)
        .thenThrow(new IllegalStateException())
        .thenReturn(3L);
    deliver(10);
    assertThrows(FallbackException.class, () -> deliver(5));
    deliver(10);
    verify(store).takeOver(new GroupPartition("group", "payments", 0), 3, 10);
  }

  /** G5: the app seeks back when Kafka assigns the partition. */
  @Test
  void takesOverFromThePositionChosenOnAssignment() {
    when(consumer.committed(Set.of(PARTITION)))
        .thenReturn(Map.of(PARTITION, new OffsetAndMetadata(20)));
    deliver(5);
    seekAware().onPartitionsAssigned(Map.of(PARTITION, 20L), null);
    deliver(7);

    verify(store).takeOver(new GroupPartition("group", "payments", 0), 1, 7);
  }

  /** G3: healthy events on interleaved partitions make no store calls after takeover. */
  @Test
  void tracksPositionsPerPartition() {
    deliver(100);
    deliver(1, 5);
    verify(store, times(2)).raiseEpoch(any());
    verify(store, times(2)).takeOver(any(), anyLong(), anyLong());

    deliver(101);
    deliver(1, 6);
    verifyNoMoreInteractions(store);
  }

  /** G1: held without its raw parts, the event would lose its key and value. */
  @ParameterizedTest
  @CsvSource({"1, 2", "1,", ", 2", ","})
  void refusesARecordThatAnInterceptorReplaced(@Nullable Long key, @Nullable Long value) {
    var replaced = new ConsumerRecord<>("payments", 0, 0, key, value);

    assertThrows(IllegalStateException.class, () -> listener.onMessage(replaced, null, consumer));
    assertEquals(0, handled.get());
  }

  private void deliver(long position) {
    deliver(0, position);
  }

  private void deliver(int partition, long position) {
    var record =
        new ConsumerRecord<Long, Long>(
            "payments",
            partition,
            position,
            0,
            TimestampType.CREATE_TIME,
            ConsumerRecord.NULL_SIZE,
            ConsumerRecord.NULL_SIZE,
            null,
            null,
            new RecordHeaders(),
            Optional.empty());
    listener.onMessage(record, null, consumer);
  }

  private ConsumerSeekAware seekAware() {
    return (ConsumerSeekAware) listener;
  }

  @SuppressWarnings("unchecked")
  private AcknowledgingConsumerAwareMessageListener<Long, Long> wrappedListener() {
    var settings = new ContainerProperties("payments");
    settings.setGroupId("group");
    settings.setMessageListener(
        (AcknowledgingConsumerAwareMessageListener<Long, Long>)
            (record, acknowledgment, consumer) -> handled.incrementAndGet());
    var factory = new DefaultKafkaConsumerFactory<Long, Long>(Map.of());
    var container = new ConcurrentMessageListenerContainer<>(factory, settings);
    OrderedRetryListener.wrap(container, "handle", store, RETRIES);
    return (AcknowledgingConsumerAwareMessageListener<Long, Long>)
        container.getContainerProperties().getMessageListener();
  }
}
