package io.github.ap3008.orka.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.test.context.TestPropertySource;

/** The control for {@link RetryTopicTest}: the same traffic, the plain listener, no failures. */
@TestPropertySource(properties = "demo.setup=plain")
class RetryTopicPlainTest extends OnePartitionTraffic {

  @Test
  void plainListenerWithoutFailuresKeepsG2() {
    assertEquals(List.of(), sendAndCheck(Duration.ZERO, Duration.ZERO).violations());
  }
}
