package io.github.ap3008.orka.benchmarks;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Base64;
import org.HdrHistogram.Histogram;

/**
 * The delays of many events in microseconds, precise to three digits. The first three values are
 * null if there were no events.
 *
 * @param histogram everything, in HdrHistogram's compressed encoding and Base64, so that the
 *     histograms of several runs can be added up
 */
record Delays(Long p50, Long p99, Long maximum, String histogram) {

  static Delays of(Histogram histogram) {
    var buffer = ByteBuffer.allocate(histogram.getNeededByteBufferCapacity());
    var length = histogram.encodeIntoCompressedByteBuffer(buffer);
    var encoded = Base64.getEncoder().encodeToString(Arrays.copyOf(buffer.array(), length));
    return histogram.getTotalCount() == 0
        ? new Delays(null, null, null, encoded)
        : new Delays(
            histogram.getValueAtPercentile(50),
            histogram.getValueAtPercentile(99),
            histogram.getMaxValue(),
            encoded);
  }
}
