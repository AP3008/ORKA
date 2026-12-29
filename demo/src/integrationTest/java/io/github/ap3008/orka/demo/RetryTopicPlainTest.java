package io.github.ap3008.orka.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.github.ap3008.orka.core.testing.OrderChecker.Report;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.test.context.TestPropertySource;

/** The control for {@link RetryTopicTest}: the same traffic, the plain listener, no failures. */
@TestPropertySource(properties = "demo.setup=plain")
class RetryTopicPlainTest extends RetryTopicTraffic {

  @Test
  void plainListenerWithoutFailuresKeepsG2() {
    assertEquals(new Report(List.of(), 0, 0), run(Duration.ZERO, Duration.ZERO));
  }
}
