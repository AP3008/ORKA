package io.github.ap3008.orka.benchmarks;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * One result file.
 *
 * @param halfOfMaximum where the load came from, or null if it was given as a number
 * @param application the settings of the demo app, those from its own file included
 * @param postgres the settings of PostgreSQL that decide what a write costs
 * @param outcome null for a search
 * @param maximum null for a single run
 * @param eventCosts null unless this is what they were measured for. Then there is no outcome.
 */
record Result(
    String size,
    Setup setup,
    Instant startTime,
    Commit commit,
    Machine machine,
    Versions versions,
    Settings settings,
    HalfOfMaximum halfOfMaximum,
    Map<String, String> application,
    Map<String, String> postgres,
    Outcome outcome,
    MaximumSearch.Maximum maximum,
    List<EventCost> eventCosts) {

  static final JsonMapper JSON =
      JsonMapper.builder().enable(SerializationFeature.INDENT_OUTPUT).build();

  /** Writes a new file and returns it. */
  Path write(Path folder) throws IOException {
    Files.createDirectories(folder);
    var name = "%s-%s-%s.json".formatted(startTime.toString().replace(':', '-'), size, setup);
    var file = Files.createFile(folder.resolve(name));
    JSON.writeValue(file, this);
    return file;
  }
}
