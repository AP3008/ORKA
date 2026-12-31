package io.github.ap3008.orka.benchmarks;

import com.sun.management.OperatingSystemMXBean;
import com.sun.management.ThreadMXBean;
import java.lang.management.ManagementFactory;
import java.util.Arrays;

/**
 * The CPU time and memory of this process. The generator's threads, which are the one that sends
 * and the Kafka producer's own, are counted apart. Everything else is the app's: its threads, also
 * those that have ended, the JIT compiler and the garbage collector. The collector also cleans up
 * after the generator, and that part can't be separated.
 *
 * @param events how many events were handled meanwhile
 * @param heapAfterGcBytes what is left after a full collection at the end, with no event waiting.
 *     It includes the generator and the measurement itself.
 */
record Usage(
    long events,
    long appCpuMicros,
    long generatorCpuMicros,
    long appAllocatedBytes,
    long generatorAllocatedBytes,
    long heapAfterGcBytes) {

  private static final OperatingSystemMXBean PROCESS =
      ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class);
  private static final ThreadMXBean THREADS =
      ManagementFactory.getPlatformMXBean(ThreadMXBean.class);

  /** Measures from {@link #start} to {@link #stop}. */
  static final class Meter {
    private final long sender = Thread.currentThread().threadId();
    private Totals before;

    /** Create it on the thread that sends. */
    Meter() {}

    synchronized void start() {
      before = Totals.now(sender);
    }

    /** Also runs a full garbage collection, after everything else is read. */
    synchronized Usage stop(long events) {
      var after = Totals.now(sender);
      System.gc();
      var heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
      var generatorCpu = after.generatorCpu - before.generatorCpu;
      var generatorAllocated = after.generatorAllocated - before.generatorAllocated;
      return new Usage(
          events,
          (after.cpu - before.cpu - generatorCpu) / 1_000,
          generatorCpu / 1_000,
          after.allocated - before.allocated - generatorAllocated,
          generatorAllocated,
          heap);
    }
  }

  private record Totals(long cpu, long generatorCpu, long allocated, long generatorAllocated) {

    static Totals now(long sender) {
      var generator =
          Arrays.stream(THREADS.getThreadInfo(THREADS.getAllThreadIds()))
              .filter(thread ->
                  thread != null
                      && (thread.getThreadId() == sender
                          || thread.getThreadName().startsWith("kafka-producer-network-thread")))
              .mapToLong(thread -> thread.getThreadId())
              .toArray();
      return new Totals(
          PROCESS.getProcessCpuTime(),
          Arrays.stream(THREADS.getThreadCpuTime(generator)).sum(),
          THREADS.getTotalThreadAllocatedBytes(),
          Arrays.stream(THREADS.getThreadAllocatedBytes(generator)).sum());
    }
  }
}
