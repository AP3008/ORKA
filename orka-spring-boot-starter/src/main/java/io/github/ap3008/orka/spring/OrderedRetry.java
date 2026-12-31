package io.github.ap3008.orka.spring;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Puts ORKA around the {@code @KafkaListener} method that also carries this annotation. It works
 * without any setting.
 *
 * <p>Spring Kafka itself logs malformed {@code spring_json_header_types} headers at ERROR,
 * including their contents, even without ORKA. If that could expose customer data, turn off the
 * logger {@code org.springframework.kafka.support.JsonKafkaHeaderMapper}.
 *
 * <p>Each setting belongs to this listener only. Its value can be a placeholder, so that it comes
 * from {@code application.yml}:
 *
 * <pre>{@code
 * @OrderedRetry(maxAttempts = "${payments.attempts}", maxDelay = "5m")
 * @KafkaListener(topics = "payments", groupId = "transfers")
 * void handle(Payment payment) { ... }
 * }</pre>
 *
 * <p>Durations are written as in the rest of Spring Boot: {@code 500ms}, {@code 1s}, {@code 5m}. A
 * value that isn't allowed stops the application when it starts.
 *
 * <p>To share settings between listeners, put this on an annotation of your own, which can pass
 * values on with Spring's {@code @AliasFor}.
 */
@Documented
@Target({ElementType.METHOD, ElementType.ANNOTATION_TYPE})
@Retention(RetentionPolicy.RUNTIME)
public @interface OrderedRetry {

  /**
   * How many times one event may fail, counting its first run, before its key needs attention and
   * is no longer retried. 1 or more, and 100 by default; {@code 1} means no retries.
   *
   * <p>With the default delays, 100 attempts take about 94 minutes. More attempts survive a longer
   * outage without an operator. Fewer tell you earlier about an event that can never succeed. Until
   * then, the later events of its key wait.
   */
  String maxAttempts() default "100";

  /**
   * How long an event waits after its first failure. Above 0, and 1 second by default. The wait
   * doubles with each further failure, up to {@link #maxDelay}, and each wait is up to 20% shorter
   * or longer at random.
   *
   * <p>A short wait gets a customer going again sooner after a brief failure, but calls a system
   * that is in trouble more often. Workers look for due events once a second, so a wait below
   * {@code 1s} can still take about a second.
   */
  String initialDelay() default "1s";

  /**
   * The longest wait between two attempts, before the random 20%. At least {@link #initialDelay},
   * and at most 365 days. 60 seconds by default.
   *
   * <p>After a long outage, a key can wait this long before ORKA notices that everything works
   * again. A shorter one notices sooner, but retries more often during the outage and uses up
   * {@link #maxAttempts} sooner.
   */
  String maxDelay() default "60s";

  /**
   * How many events may be held for one partition at a time. 1 or more, and 10,000 by default. At
   * the limit, the first event that has to be held stops its consumer thread until there is room,
   * and other customers wait too. No event is lost.
   *
   * <p>A higher limit survives a longer outage, but needs more space in your database. While Kafka
   * delivers old events again after a reset of the consumer group, the limit doesn't apply.
   */
  String maxHeldPerPartition() default "10000";

  /**
   * How many events of this listener can be retried at once, on each instance of the application. 1
   * or more, and 4 by default. Each worker is a thread of its own beside the consumer threads, so
   * the method must be safe to run on several threads at once, for different keys.
   *
   * <p>More workers clear many held keys faster, but take more connections from the application's
   * pool. A worker uses one for a moment, to look for a due key, to renew its claim and to save a
   * result, but not while the method runs. If the pool is too small, retries wait for a connection,
   * and so does the rest of the application. So keep the workers of all listeners together well
   * below the size of the pool, which is 10 by default in Spring Boot.
   */
  String workers() default "4";
}
