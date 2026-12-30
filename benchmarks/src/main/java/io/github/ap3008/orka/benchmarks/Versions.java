package io.github.ap3008.orka.benchmarks;

import java.util.Objects;
import org.apache.kafka.common.utils.internals.AppInfoParser;
import org.springframework.boot.SpringBootVersion;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * The versions of everything that takes part.
 *
 * @param kafkaBroker the image of the broker
 */
record Versions(
    String java,
    String springBoot,
    String springKafka,
    String kafkaBroker,
    String kafkaClients,
    String postgres,
    String orka) {

  static Versions current(String kafkaBroker, String postgres) {
    return new Versions(
        Runtime.version().toString(),
        SpringBootVersion.getVersion(),
        KafkaTemplate.class.getPackage().getImplementationVersion(),
        kafkaBroker,
        AppInfoParser.getVersion(),
        postgres,
        Objects.requireNonNull(System.getProperty("orka.version")));
  }
}
