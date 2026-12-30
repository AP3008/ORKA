package io.github.ap3008.orka.spring.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.RawEvent;
import io.github.ap3008.orka.core.testing.InMemoryHoldStore;
import io.github.ap3008.orka.spring.HeldKey;
import io.github.ap3008.orka.spring.OrkaOperations;
import io.github.ap3008.orka.spring.OrkaRefusedException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.FieldSource;
import org.junit.jupiter.params.provider.ValueSource;

/** What the public bean adds to the store: ids, checks of its input, and refusals. */
class StoreOperationsTest {

  private static final String GROUP = "zahlungen/ü 1";
  private static final String HASH = "ab".repeat(32);

  static final List<String> MALFORMED =
      List.of(
          "",
          "sam",
          "not base64!",
          id("0/" + HASH + "/transfers"),
          id("0/" + HASH + "//payments"),
          id("0/" + HASH + "/transfers/"),
          id("-1/" + HASH + "/transfers/payments"),
          id("+1/" + HASH + "/transfers/payments"),
          id("99999999999/" + HASH + "/transfers/payments"),
          id("0/" + HASH.toUpperCase(Locale.ROOT) + "/transfers/payments"),
          id("0/" + HASH.substring(2) + "/transfers/payments"),
          id("0/" + HASH + "ab/transfers/payments"),
          id("0/" + HASH + "/transfers/pay\0ments"),
          id("0/" + HASH + "/transfers/payments") + "=");

  private final InMemoryHoldStore store = new InMemoryHoldStore();
  private final OrkaOperations orka = new StoreOperations(() -> store);

  /** G1. The id is all that an endpoint gets back from a browser. */
  @Test
  void anIdFromTheListIsEnoughToActOnItsKey() {
    hold(GROUP, 3, 1, null);
    hold(GROUP, 3, 2, "priya");

    var keys = orka.list(GROUP, "transfers", true, null, 10);
    assertThat(keys).hasSize(2);
    for (var key : keys) {
      assertThat(key.id()).matches("[A-Za-z0-9_-]+");
      orka.retry(key.id());
    }
    assertThat(orka.list(GROUP, "transfers", true, null, 10)).isEmpty();

    var alone = keys.stream().filter(key -> key.key() == null).findFirst().orElseThrow();
    orka.skip(alone.id(), 1, "Ada", "bad data");
    assertThat(orka.list(GROUP, "transfers", false, null, 10))
        .extracting(HeldKey::oldestPosition)
        .containsExactly(2L);
  }

  /** G1. */
  @Test
  void pagesHaveEveryKeyOnceEvenIfTheLastOneIsNoLongerOnHold() {
    for (int i = 0; i < 25; i++) {
      hold("payments", i % 3, i, "customer " + i);
    }

    var seen = new ArrayList<Long>();
    List<HeldKey> page;
    String after = null;
    do {
      page = orka.list("payments", "transfers", false, after, 10);
      page.forEach(key -> seen.add(key.oldestPosition()));
      after = page.getLast().id();
      orka.skip(after, page.getLast().oldestPosition(), "Ada", "bad data");
    } while (page.size() == 10);

    assertThat(seen).hasSize(25).doesNotHaveDuplicates();
  }

  @ParameterizedTest
  @FieldSource("MALFORMED")
  void refusesAMalformedIdBeforeItUsesTheDatabase(String id) {
    var offline =
        new StoreOperations(() -> {
          throw new AssertionError("used the database");
        });

    for (var call :
        List.<Runnable>of(
            () -> offline.retry(id),
            () -> offline.skip(id, 1, "Ada", "bad data"),
            () -> offline.list("payments", "transfers", false, id, 10))) {
      assertThatIllegalArgumentException()
          .isThrownBy(call::run)
          .withNoCause()
          .withMessage("The id is not one from ORKA's list of held keys.");
    }
  }

  @Test
  void refusesAPageAfterAKeyOfAnotherGroupOrTopic() {
    hold("payments", 0, 1, "sam");
    var id = orka.list("payments", "transfers", false, null, 1).getFirst().id();

    assertThatIllegalArgumentException()
        .isThrownBy(() -> orka.list("other", "transfers", false, id, 10));
    assertThatIllegalArgumentException()
        .isThrownBy(() -> orka.list("payments", "other", false, id, 10));
    assertThatIllegalArgumentException()
        .isThrownBy(() -> orka.list("payments", "transfers", false, null, 0));
  }

  /** G1. */
  @ParameterizedTest
  @ValueSource(strings = {"", " \n", "A\0da"})
  void refusesANameOrReasonThatIsBlankOrHasANul(String text) {
    hold("payments", 0, 1, "sam");
    var id = orka.list("payments", "transfers", false, null, 1).getFirst().id();

    assertThatIllegalArgumentException()
        .isThrownBy(() -> orka.skip(id, 1, text, "bad data"))
        .withMessageContaining("operator's name");
    assertThatIllegalArgumentException()
        .isThrownBy(() -> orka.skip(id, 1, "Ada", text))
        .withMessageContaining("reason");

    assertThat(orka.list("payments", "transfers", false, null, 1)).hasSize(1);
  }

  /** G1 and G2. */
  @Test
  void saysWhyItRefuses() {
    hold("payments", 0, 1, "sam");
    var id = orka.list("payments", "transfers", false, null, 1).getFirst().id();
    assertRefused(() -> orka.skip(id, 2, "Ada", "bad data"), "not its key's oldest held event");

    var partition = new GroupPartition("payments", "transfers", 0);
    long epoch = store.raiseEpoch(partition);
    store.takeOver(partition, epoch, 0);
    assertRefused(() -> orka.skip(id, 1, "Ada", "bad data"), "replaying");
    store.endReplay(partition, epoch);

    orka.retry(id);
    store.claim("payments", "transfers", Duration.ofHours(1));
    assertRefused(() -> orka.retry(id), "right now");
    assertRefused(() -> orka.skip(id, 1, "Ada", "bad data"), "right now");

    store.finish(partition, 1);
    assertRefused(() -> orka.retry(id), "not on hold");
    assertRefused(() -> orka.skip(id, 1, "Ada", "bad data"), "not on hold");
  }

  @Test
  void toStringShowsNoCustomerData() {
    hold("payments", 0, 1, "sam");

    var sam = orka.list("payments", "transfers", false, null, 1).getFirst();

    assertThat(sam.key()).isEqualTo("sam".getBytes(UTF_8));
    assertThat(sam.error()).isEqualTo("secret");
    assertThat(sam)
        .hasToString(
            "HeldKey[group=payments, topic=transfers, partition=0, oldestPosition=1, heldEvents=1, needsAttention=true]");
  }

  private static void assertRefused(Runnable call, String why) {
    assertThatExceptionOfType(OrkaRefusedException.class)
        .isThrownBy(call::run)
        .withMessageContaining(why);
  }

  /** The key needs attention at once. */
  private void hold(String group, int partition, long position, String key) {
    var id = new GroupPartition(group, "transfers", partition);
    var bytes = key == null ? null : key.getBytes(UTF_8);
    var event = new RawEvent(position, 1234, "CreateTime", null, bytes, new byte[] {9}, List.of());
    byte[] hash = new byte[32];
    hash[0] = (byte) (position * 100);
    hash[31] = (byte) position;
    store.hold(id, store.raiseEpoch(id), hash, event, "secret", null);
  }

  private static String id(String text) {
    return Base64.getUrlEncoder().withoutPadding().encodeToString(text.getBytes(UTF_8));
  }
}
