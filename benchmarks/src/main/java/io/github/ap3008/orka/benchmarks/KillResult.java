package io.github.ap3008.orka.benchmarks;

import io.github.ap3008.orka.demo.RandomKills;
import io.github.ap3008.orka.demo.Traffic;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Map;

/**
 * One result file of B6.
 *
 * @param traffic the whole plan, of which only the events until the last kill were sent. Its seed
 *     also decides the failures and the kills.
 * @param runsPerFailure one handler run in this many fails at random
 * @param longestWaitMillis less than this passes between the moment both apps work again and the
 *     next kill, at random
 * @param application the settings of the demo app, those from its own file included
 * @param postgres the settings of PostgreSQL that decide what a write costs
 */
record KillResult(
    String size,
    Setup setup,
    Instant startTime,
    Commit commit,
    Machine machine,
    Versions versions,
    Traffic traffic,
    int runsPerFailure,
    long longestWaitMillis,
    Map<String, String> application,
    Map<String, String> postgres,
    RandomKills.Outcome outcome) {

  void write(Path folder) throws IOException {
    Result.JSON.writeValue(Files.createFile(folder.resolve(setup + ".json")), this);
  }
}
