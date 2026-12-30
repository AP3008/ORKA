package io.github.ap3008.orka.core.testing;

import com.github.dockerjava.api.command.InspectContainerResponse;
import java.io.IOException;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The Java and PostgreSQL that the tests really run on. The system properties {@code
 * orka.test.java} (the build's own Java by default) and {@code orka.test.postgres} (18 by default)
 * choose them:
 *
 * <pre>{@code
 * ./gradlew :orka-store-postgres:test -Dorka.test.java=21 -Dorka.test.postgres=15
 * }</pre>
 */
public final class TestVersions {

  private static final String POSTGRES = System.getProperty("orka.test.postgres", "18");

  private TestVersions() {}

  /** The version of this JVM. Fails if it isn't the chosen one. */
  public static String java() {
    var version = Runtime.version();
    int chosen = Integer.getInteger("orka.test.java", version.feature());
    if (version.feature() != chosen) {
      throw new AssertionError("Runs on Java " + version + " instead of " + chosen);
    }
    return version.toString();
  }

  /**
   * A new PostgreSQL that isn't started yet. Once it runs, it prints its version and Java's.
   * Starting it fails if either isn't the chosen one.
   */
  public static PostgreSQLContainer postgres() {
    return new PostgreSQLContainer("postgres:" + POSTGRES) {
      @Override
      protected void containerIsStarted(InspectContainerResponse container) {
        super.containerIsStarted(container);
        var version = serverVersion(this);
        if (!version.startsWith(POSTGRES + ".")) {
          throw new AssertionError("Runs on PostgreSQL " + version + " instead of " + POSTGRES);
        }
        System.out.println("TESTED ON: PostgreSQL " + version + ", Java " + java());
      }
    };
  }

  private static String serverVersion(PostgreSQLContainer postgres) {
    try {
      var psql =
          postgres.execInContainer(
              "psql",
              "--username=" + postgres.getUsername(),
              "--dbname=" + postgres.getDatabaseName(),
              "--tuples-only",
              "--no-align",
              "--command=show server_version");
      return (psql.getStdout() + psql.getStderr()).strip();
    } catch (IOException e) {
      throw new AssertionError(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }
}
