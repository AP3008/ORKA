package io.github.ap3008.orka.demo;

import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.springframework.stereotype.Component;

/**
 * Keeps every handler run of this application instance in memory. The benchmarks replace it with
 * one that only measures.
 */
@Component
public class RunLog {

  private final Queue<HandlerRun> runs = new ConcurrentLinkedQueue<>();

  protected void add(HandlerRun run) {
    runs.add(run);
  }

  /** Returns a copy of the runs so far, in the order they finished. */
  public List<HandlerRun> runs() {
    return List.copyOf(runs);
  }
}
