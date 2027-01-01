package io.github.ap3008.orka.demo;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** The demo app, in a process of its own that a test can kill. */
final class DemoProcess {

  static final List<String> JVM_OPTIONS = List.of("-Xmx192m", "-XX:ActiveProcessorCount=2");

  /**
   * What every app gets. The group uses the {@code classic} protocol, the default of Kafka's
   * clients. There, the app chooses the session timeout, and 6 s is the shortest that a broker
   * allows by default.
   */
  static final Map<String, String> SETTINGS =
      Map.of(
          "spring.profiles.active", "crash",
          "spring.kafka.consumer.properties[session.timeout.ms]", "6000",
          "spring.kafka.consumer.properties[group.protocol]", "classic",
          "logging.level.root", "WARN");

  private DemoProcess() {}

  /**
   * Starts a process. The caller must kill it.
   *
   * @param app the class to run
   * @param topic also the name of the consumer group
   * @param settings {@code --demo.setup} and further system properties ({@code -D}) and Spring
   *     settings ({@code --})
   */
  static Process start(
      Class<?> app,
      Path output,
      KafkaContainer kafka,
      PostgreSQLContainer postgres,
      String url,
      String topic,
      String... settings)
      throws IOException {
    var command =
        new ArrayList<>(
            List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString()));
    command.addAll(JVM_OPTIONS);
    command.addAll(List.of(settings).stream().filter(it -> it.startsWith("-D")).toList());
    command.addAll(
        List.of(
            "-cp",
            System.getProperty("demo.classpath", System.getProperty("java.class.path")),
            app.getName(),
            "--demo.topic=" + topic,
            "--spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers(),
            "--spring.kafka.consumer.group-id=" + topic,
            "--spring.datasource.url=" + url,
            "--spring.datasource.username=" + postgres.getUsername(),
            "--spring.datasource.password=" + postgres.getPassword()));
    SETTINGS.forEach((name, value) -> command.add("--" + name + "=" + value));
    command.addAll(List.of(settings).stream().filter(it -> it.startsWith("--")).toList());
    return new ProcessBuilder(command)
        .redirectErrorStream(true)
        .redirectOutput(output.toFile())
        .start();
  }
}
