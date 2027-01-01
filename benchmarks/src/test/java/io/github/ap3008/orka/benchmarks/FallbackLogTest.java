package io.github.ap3008.orka.benchmarks;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.ap3008.orka.core.internal.FallbackException;
import java.lang.reflect.Proxy;
import java.util.List;
import org.apache.commons.logging.LogFactory;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.listener.MessageListenerContainer;

/** Reads the line that ORKA logs once at the start of each fallback. */
class FallbackLogTest {

  private static final String LINE =
      "ORKA could not finish the event at position %d of payments-%d, because of a %s. It waits one"
          + " second before trying again.";

  @Test
  void countsStopsAtTheHoldLimitApartFromOthers() {
    var log = FallbackLog.listen();
    var orka = LogFactory.getLog(FallbackLog.LOGGER);

    orka.warn(LINE.formatted(5, 3, "io.github.ap3008.orka.core.internal.FallbackException"));
    orka.warn(LINE.formatted(9, 3, "io.github.ap3008.orka.core.internal.FallbackException"));
    orka.warn(LINE.formatted(5, 11, "io.github.ap3008.orka.core.internal.FallbackException"));
    orka.warn(LINE.formatted(6, 0, "java.lang.IllegalStateException"));
    orka.warn("Another text");
    orka.info("ORKA fallback ended for payments-3");

    assertEquals(new FallbackLog.Summary(3, 2, 2), log.summary());
  }

  /**
   * ORKA's own handler must still write what this looks for. Otherwise B5 would say that the limit
   * was never reached.
   */
  @Test
  void recognizesTheLineOfOrkasHandler() throws Exception {
    var log = FallbackLog.listen();
    var create = Class.forName(FallbackLog.LOGGER).getDeclaredConstructor();
    create.setAccessible(true);
    var handler = (CommonErrorHandler) create.newInstance();
    var createFailure = FallbackException.class.getDeclaredConstructor(String.class);
    createFailure.setAccessible(true);
    var failure =
        new ListenerExecutionFailedException("failed", createFailure.newInstance("the limit"));
    var stoppedContainer =
        (MessageListenerContainer)
            Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[] {MessageListenerContainer.class},
                (proxy, method, arguments) ->
                    method.getReturnType() == boolean.class ? false : null);
    var partition = new TopicPartition("payments", 3);

    try (var consumer = new MockConsumer<String, String>("earliest")) {
      consumer.assign(List.of(partition));
      assertThrows(
          KafkaException.class,
          () ->
              handler.handleRemaining(
                  failure,
                  List.of(new ConsumerRecord<>("payments", 3, 5, "sam", "deposit")),
                  consumer,
                  stoppedContainer));
    }

    assertEquals(new FallbackLog.Summary(1, 1, 0), log.summary());
  }
}
