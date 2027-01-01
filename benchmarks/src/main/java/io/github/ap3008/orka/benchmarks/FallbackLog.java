package io.github.ap3008.orka.benchmarks;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import java.util.HashSet;
import java.util.Set;
import java.util.regex.Pattern;
import org.slf4j.LoggerFactory;

/**
 * Counts how often ORKA stopped a partition, from the line that it logs once at the start of each
 * fallback. Nothing is written anywhere, so it costs next to nothing, and only while ORKA stops.
 *
 * <p>ORKA's own exception is the cause only if the partition is at its hold limit. In every other
 * fallback, what failed is named. Only the first reason of a fallback is logged, so one that meets
 * the limit later counts as another.
 */
final class FallbackLog extends AppenderBase<ILoggingEvent> {

  /**
   * @param atLimit how often a partition stopped because of its hold limit. It goes on as soon as
   *     there is room for one event, and the next one that needs holding can stop it again.
   * @param partitionsAtLimit how many partitions that happened to
   * @param others how often one stopped for another reason
   */
  record Summary(long atLimit, int partitionsAtLimit, long others) {}

  static final String LOGGER = "io.github.ap3008.orka.spring.internal.FallbackErrorHandler";

  private static final Pattern AT_LIMIT =
      Pattern.compile("of \\S+-(\\d+), because of a \\S+\\.FallbackException\\. ");

  private final Set<String> partitions = new HashSet<>();
  private long atLimit;
  private long others;

  /** Call it after the app has started, because Spring Boot sets up the logging anew. */
  static FallbackLog listen() {
    var logger = (Logger) LoggerFactory.getLogger(LOGGER);
    var log = new FallbackLog();
    log.setContext(logger.getLoggerContext());
    log.start();
    logger.setLevel(Level.WARN);
    logger.setAdditive(false);
    logger.addAppender(log);
    return log;
  }

  @Override
  protected synchronized void append(ILoggingEvent line) {
    var limit = AT_LIMIT.matcher(line.getFormattedMessage());
    if (limit.find()) {
      atLimit++;
      partitions.add(limit.group(1));
    } else {
      others++;
    }
  }

  synchronized Summary summary() {
    return new Summary(atLimit, partitions.size(), others);
  }
}
