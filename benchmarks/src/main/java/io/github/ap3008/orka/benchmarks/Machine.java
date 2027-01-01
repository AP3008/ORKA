package io.github.ap3008.orka.benchmarks;

import com.sun.management.OperatingSystemMXBean;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryManagerMXBean;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * The machine, without anything that names it or its user, because results are public.
 *
 * @param memoryBytes in whole MiB, because it can differ by some KiB after a reboot
 */
record Machine(
    String cpu,
    int cores,
    long memoryBytes,
    String os,
    String architecture,
    long maxHeapBytes,
    List<String> garbageCollectors) {

  static Machine current() throws IOException, InterruptedException {
    var system = ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class);
    return new Machine(
        cpu(system.getName()),
        system.getAvailableProcessors(),
        system.getTotalMemorySize() >> 20 << 20,
        system.getName() + " " + system.getVersion(),
        system.getArch(),
        Runtime.getRuntime().maxMemory(),
        ManagementFactory.getGarbageCollectorMXBeans().stream()
            .map(MemoryManagerMXBean::getName)
            .toList());
  }

  private static String cpu(String os) throws IOException, InterruptedException {
    if (os.startsWith("Mac")) {
      return Commit.output("sysctl", "-n", "machdep.cpu.brand_string");
    }
    try (var lines = Files.lines(Path.of("/proc/cpuinfo"))) {
      return lines
          .filter(line -> line.startsWith("model name"))
          .map(line -> line.substring(line.indexOf(':') + 1).strip())
          .findFirst()
          .orElse("unknown");
    }
  }
}
