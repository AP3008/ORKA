package io.github.ap3008.orka.spring.internal;

import io.github.ap3008.orka.core.internal.RetrySettings;
import io.github.ap3008.orka.spring.OrderedRetry;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.Objects;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.util.StringValueResolver;

/** The settings that {@link OrderedRetry} gives one listener. */
record ListenerSettings(RetrySettings retries, int workers) {

  /**
   * Reads and checks the settings of a method.
   *
   * @param placeholders replaces every <code>${...}</code> in a text
   * @throws IllegalStateException if a value is not allowed, with a message that names the method,
   *     the setting and the value
   */
  static ListenerSettings read(Method method, StringValueResolver placeholders) {
    var annotation =
        Objects.requireNonNull(
            AnnotatedElementUtils.findMergedAnnotation(method, OrderedRetry.class));
    try {
      return read(annotation, placeholders);
    } catch (IllegalArgumentException e) {
      throw new IllegalStateException(
          "@OrderedRetry on %s has a setting that isn't allowed: %s"
              .formatted(UnsupportedSettings.name(method), e.getMessage()),
          e);
    }
  }

  private static ListenerSettings read(OrderedRetry annotation, StringValueResolver placeholders) {
    var maxAttempts = Setting.read("maxAttempts", annotation.maxAttempts(), placeholders);
    var initialDelay = Setting.read("initialDelay", annotation.initialDelay(), placeholders);
    var maxDelay = Setting.read("maxDelay", annotation.maxDelay(), placeholders);
    var maxHeldPerPartition =
        Setting.read("maxHeldPerPartition", annotation.maxHeldPerPartition(), placeholders);
    var workers = Setting.read("workers", annotation.workers(), placeholders);
    try {
      var retries =
          new RetrySettings(
              initialDelay.duration(),
              maxDelay.duration(),
              maxAttempts.number(),
              maxHeldPerPartition.number());
      if (workers.number() < 1) {
        throw new IllegalArgumentException("workers must be 1 or more, but is " + workers.value);
      }
      return new ListenerSettings(retries, workers.number());
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          "%s. All of them: %s, %s, %s, %s, %s."
              .formatted(
                  e.getMessage(),
                  maxAttempts,
                  initialDelay,
                  maxDelay,
                  maxHeldPerPartition,
                  workers),
          e);
    }
  }

  /**
   * @param written the text in the annotation
   * @param value the same text without placeholders
   */
  private record Setting(String name, String written, String value) {

    static Setting read(String name, String written, StringValueResolver placeholders) {
      try {
        return new Setting(name, written, String.valueOf(placeholders.resolveStringValue(written)));
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException(name + " can't be read. " + e.getMessage(), e);
      }
    }

    int number() {
      try {
        return Integer.parseInt(value.strip());
      } catch (NumberFormatException e) {
        throw new IllegalArgumentException(
            "%s must be a whole number from 1 to %d, but is %s"
                .formatted(name, Integer.MAX_VALUE, value),
            e);
      }
    }

    Duration duration() {
      try {
        return DurationStyle.detectAndParse(value.strip());
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException(
            "%s must be a duration like 500ms, 1s or 5m, but is %s".formatted(name, value), e);
      }
    }

    @Override
    public String toString() {
      return "%s = \"%s\"".formatted(name, written)
          + (value.equals(written) ? "" : " (\"%s\")".formatted(value));
    }
  }
}
