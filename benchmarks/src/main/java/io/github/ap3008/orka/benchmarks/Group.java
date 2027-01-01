package io.github.ap3008.orka.benchmarks;

import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.zip.DataFormatException;
import org.HdrHistogram.Histogram;

/** What was measured for one group of customers, without the warm-up. */
record Group(Counts counts, Delays delayMicros) {

  /**
   * The p50 if events without a successful run count as slower than all others. It is infinite if
   * they are more than half.
   */
  double p50MillisOfAll() {
    return millisOfAll(50, delayMicros.p50());
  }

  /** As {@link #p50MillisOfAll}, and infinite if they are more than 1%. */
  double p99MillisOfAll() {
    return millisOfAll(99, delayMicros.p99());
  }

  private double millisOfAll(double percent, Long microsOfFinished) {
    if (counts.handled() == counts.sent()) {
      return microsOfFinished / 1000.0;
    }
    double percentile = percent * counts.sent() / counts.handled();
    if (percentile > 100) {
      return Double.POSITIVE_INFINITY;
    }
    try {
      var bytes = Base64.getDecoder().decode(delayMicros.histogram());
      return Histogram.decodeFromCompressedByteBuffer(ByteBuffer.wrap(bytes), 0)
              .getValueAtPercentile(percentile)
          / 1000.0;
    } catch (DataFormatException broken) {
      throw new IllegalArgumentException("A histogram can't be read.", broken);
    }
  }
}
