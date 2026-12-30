package io.github.ap3008.orka.benchmarks;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.IOException;

/**
 * The code that ran.
 *
 * @param uncommittedChanges whether the worktree had any, so that the commit isn't the whole truth
 */
record Commit(String id, boolean uncommittedChanges) {

  static Commit current() throws IOException, InterruptedException {
    return new Commit(
        output("git", "rev-parse", "HEAD"), !output("git", "status", "--porcelain").isEmpty());
  }

  static String output(String... command) throws IOException, InterruptedException {
    var process =
        new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT).start();
    var output = new String(process.getInputStream().readAllBytes(), UTF_8).strip();
    if (process.waitFor() != 0) {
      throw new IOException("Failed: " + String.join(" ", command));
    }
    return output;
  }
}
