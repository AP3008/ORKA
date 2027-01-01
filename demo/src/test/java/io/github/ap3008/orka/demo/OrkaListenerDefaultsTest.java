package io.github.ap3008.orka.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.github.ap3008.orka.spring.OrderedRetry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.core.env.StandardEnvironment;

class OrkaListenerDefaultsTest {

  /** The demo only makes the limit changeable. Everything that uses it must get ORKA's own. */
  @Test
  void theHoldLimitIsOrkasDefault() throws Exception {
    var used =
        OrkaListener.class
            .getDeclaredMethod("onPayment", ConsumerRecord.class)
            .getAnnotation(OrderedRetry.class)
            .maxHeldPerPartition();

    assertEquals(
        OrderedRetry.class.getMethod("maxHeldPerPartition").getDefaultValue(),
        new StandardEnvironment().resolveRequiredPlaceholders(used));
  }
}
