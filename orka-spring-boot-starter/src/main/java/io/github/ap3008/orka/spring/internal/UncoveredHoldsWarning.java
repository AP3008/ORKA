package io.github.ap3008.orka.spring.internal;

import static java.util.stream.Collectors.toSet;

import io.github.ap3008.orka.spring.OrderedRetry;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationListener;
import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

/**
 * Warns once after startup about held events that no {@link OrderedRetry} listener of this app
 * covers, for example because the annotation was removed or the group was renamed.
 *
 * <p>It looks on a thread of its own, so a slow database can't delay the app, and it never makes
 * the app fail.
 */
final class UncoveredHoldsWarning implements ApplicationListener<ApplicationReadyEvent> {

  private static final LogAccessor LOG =
      new LogAccessor(LogFactory.getLog(UncoveredHoldsWarning.class));

  private final ApplicationContext app;
  private final OrkaDatabase database;
  private final ObjectProvider<KafkaListenerEndpointRegistry> registries;

  UncoveredHoldsWarning(
      ApplicationContext app,
      OrkaDatabase database,
      ObjectProvider<KafkaListenerEndpointRegistry> registries) {
    this.app = app;
    this.database = database;
    this.registries = registries;
  }

  /** A child context passes its own event on to its parent, which must not look a second time. */
  @Override
  public void onApplicationEvent(ApplicationReadyEvent event) {
    var ready = event.getApplicationContext();
    if (!ready.equals(app)) {
      return;
    }
    var thread =
        new Thread(
            () -> {
              try {
                warnAboutUncoveredHolds();
              } catch (SQLException | RuntimeException e) {
                if (!ready.isClosed()) {
                  LOG.warn(() ->
                      "ORKA could not look for held events that no listener in this app covers, because of a %s. It doesn't try again. The whole exception is logged at DEBUG."
                          .formatted(e.getClass().getName()));
                }
                LOG.debug(e, "Looking for held events failed");
              }
            },
            "orka-startup-check");
    thread.setDaemon(true);
    thread.start();
  }

  private void warnAboutUncoveredHolds() throws SQLException {
    var store = database.existingStore();
    if (store == null) {
      return;
    }
    var covered = covered();
    for (var count : store.countHolds()) {
      if (!covered.contains(new GroupAndTopic(count.group(), count.topic()))) {
        LOG.warn(() ->
            "Events are held that won't be retried by this app, because it has no @OrderedRetry listener for their group and topic. Number of held keys for group %s and topic %s: %d. Unless another app has one, they stay held until a listener covers them again or an operator skips them."
                .formatted(count.group(), count.topic(), count.keys()));
      }
    }
  }

  private Set<GroupAndTopic> covered() {
    return registries.stream()
        .flatMap(registry -> registry.getListenerContainers().stream())
        .filter(container ->
            container.getContainerProperties().getMessageListener()
                instanceof OrderedRetryListener<?, ?>)
        .flatMap(container ->
            Stream.of(Objects.requireNonNull(container.getContainerProperties().getTopics()))
                .map(topic ->
                    new GroupAndTopic(Objects.requireNonNull(container.getGroupId()), topic)))
        .collect(toSet());
  }

  private record GroupAndTopic(String group, String topic) {}
}
