package io.github.ap3008.orka.benchmarks;

import java.nio.file.Path;

/**
 * The load of the comparison runs: 50% of what setup A sustains, for every setup.
 *
 * @param file the result file of the search, without its folder
 */
record HalfOfMaximum(String file, int maximumEventsPerSecond, int eventsPerSecond) {

  /** Reads A's maximum and refuses one that was found under other conditions than this run. */
  static HalfOfMaximum read(Path file, Commit commit, Machine machine, Settings settings) {
    var search = Result.JSON.readValue(file, Result.class);
    if (search.maximum() == null || search.setup() != Setup.A) {
      throw new IllegalArgumentException("This isn't the result of a search with setup A.");
    }
    if (commit.uncommittedChanges()) {
      throw new IllegalArgumentException(
          "Commit first, so that A's maximum is from the same code.");
    }
    if (!search.commit().equals(commit) || !search.machine().equals(machine)) {
      throw new IllegalArgumentException("A's maximum is from another commit or machine.");
    }
    var other = search.settings();
    if (other.customers() != settings.customers()
        || other.partitions() != settings.partitions()
        || other.consumerThreads() != settings.consumerThreads()
        || other.connectionPool() != settings.connectionPool()) {
      throw new IllegalArgumentException("A's maximum was found with other settings.");
    }
    var maximum = search.maximum().eventsPerSecond();
    return new HalfOfMaximum(file.getFileName().toString(), maximum, maximum / 2);
  }
}
