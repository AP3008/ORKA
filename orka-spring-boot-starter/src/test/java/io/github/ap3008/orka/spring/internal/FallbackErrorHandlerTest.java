package io.github.ap3008.orka.spring.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.messaging.converter.MessageConversionException;

class FallbackErrorHandlerTest {

  @Test
  @ExtendWith(OutputCaptureExtension.class)
  void logsEachFallbackOnceEvenWhenTheReasonChangesOrTheThreadStops(CapturedOutput output) {
    var handler = new FallbackErrorHandler();
    var changes = new ArrayList<Boolean>();
    handler.watch((topic, stopped) -> changes.add(stopped));
    Consumer<?, ?> consumer = mock();
    MessageListenerContainer container = mock();
    for (int partition : List.of(0, 1)) {
      var record = new ConsumerRecord<>("payments", partition, 5, "sam", "deposit");
      for (var cause : List.of(new IllegalStateException("secret"), new ClassCastException())) {
        assertThrows(
            KafkaException.class,
            () -> handler.handleRemaining(cause, List.of(record), consumer, container));
      }
    }
    handler.clearThreadStateFor(List.of(new TopicPartition("payments", 0)));
    assertThat(output)
        .containsOnlyOnce("ORKA fallback ended for payments-0")
        .doesNotContain("ORKA fallback ended for payments-1");
    assertThat(changes).containsExactly(true, true, false);
    handler.clearThreadState();
    handler.clearThreadState();
    assertThat(changes).containsExactly(true, true, false, false);
    for (int partition : List.of(0, 1)) {
      assertThat(output)
          .containsOnlyOnce(
              "ORKA could not finish the event at position 5 of payments-" + partition)
          .containsOnlyOnce("ORKA fallback ended for payments-" + partition)
          .doesNotContain("secret", "sam", "deposit");
    }
  }

  static List<Exception> failures() {
    return List.of(
        new IllegalStateException(),
        new ClassCastException(),
        new NoSuchMethodException(),
        new MessageConversionException("unreadable"),
        new DeserializationException("unreadable", new byte[0], false, null));
  }

  /**
   * G1: Spring's own handler skips an event after 10 failures, and at once for all of these but the
   * first. The container isn't running, so each wait ends early.
   */
  @ParameterizedTest
  @MethodSource("failures")
  void neverSkipsAnEvent(Exception cause) {
    var handler = new FallbackErrorHandler();
    Consumer<?, ?> consumer = mock();
    var failed = new ConsumerRecord<>("payments", 0, 5, "sam", "deposit");
    var next = new ConsumerRecord<>("payments", 0, 6, "priya", "deposit");
    var failure = new ListenerExecutionFailedException("Listener failed", cause);

    for (int attempt = 0; attempt < 12; attempt++) {
      assertThrows(
          RuntimeException.class,
          () ->
              handler.handleRemaining(
                  failure, List.of(failed, next), consumer, mock(MessageListenerContainer.class)));
    }

    verify(consumer, times(12)).seek(new TopicPartition("payments", 0), 5L);
    verify(consumer, times(12)).seek(any(TopicPartition.class), anyLong());
  }
}
