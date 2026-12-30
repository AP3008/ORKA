package io.github.ap3008.orka.spring.internal;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.github.ap3008.orka.core.internal.GroupPartition;
import io.github.ap3008.orka.core.internal.OperatorStore;
import io.github.ap3008.orka.core.internal.OperatorStore.State;
import io.github.ap3008.orka.core.internal.SkipRefusedException;
import io.github.ap3008.orka.spring.HeldKey;
import io.github.ap3008.orka.spring.OrkaOperations;
import io.github.ap3008.orka.spring.OrkaRefusedException;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/** Checks what comes from outside, and passes it on to the store. */
final class StoreOperations implements OrkaOperations {

  private final Supplier<? extends OperatorStore> store;

  /**
   * @param store asked for by each call, and only after its input was checked
   */
  StoreOperations(Supplier<? extends OperatorStore> store) {
    this.store = store;
  }

  @Override
  public List<HeldKey> list(
      String group, String topic, boolean onlyNeedsAttention, @Nullable String after, int limit) {
    if (limit < 1) {
      throw new IllegalArgumentException("The limit must be 1 or more, but is " + limit);
    }
    var last = after == null ? null : Id.parse(after);
    if (last != null
        && !(last.partition().group().equals(group) && last.partition().topic().equals(topic))) {
      throw new IllegalArgumentException("The id belongs to another group or topic.");
    }
    return store
        .get()
        .list(group, topic, onlyNeedsAttention, last == null ? null : last.asHeldKey(), limit)
        .stream()
        .map(StoreOperations::heldKey)
        .toList();
  }

  private static HeldKey heldKey(OperatorStore.HeldKey held) {
    var partition = held.partition();
    return new HeldKey(
        new Id(partition, held.keyHash()).format(),
        partition.group(),
        partition.topic(),
        partition.partition(),
        held.key(),
        held.state() == State.NEEDS_ATTENTION,
        held.heldEvents(),
        held.oldestPosition(),
        held.oldestHeldAt(),
        held.attempts(),
        held.nextAttempt(),
        held.error(),
        held.running());
  }

  @Override
  public void retry(String id) {
    var key = Id.parse(id);
    switch (store.get().retry(key.partition(), key.hash())) {
      case DUE -> {}
      case RUNNING ->
          throw new OrkaRefusedException(
              "The key was not retried: a worker is running its oldest held event right now");
      case NOT_ON_HOLD ->
          throw new OrkaRefusedException("The key was not retried: it is not on hold (any more)");
    }
  }

  @Override
  public int retryAll(String group, String topic) {
    return store.get().retryAll(group, topic);
  }

  @Override
  public void skip(String id, long position, String operator, String reason) {
    var key = Id.parse(id);
    checkText("operator's name", operator);
    checkText("reason", reason);
    try {
      store.get().skip(key.partition(), key.hash(), position, operator, reason);
    } catch (SkipRefusedException e) {
      throw new OrkaRefusedException(Objects.requireNonNull(e.getMessage()));
    }
  }

  private static void checkText(String name, String text) {
    if (text.isBlank()) {
      throw new IllegalArgumentException("The " + name + " is blank.");
    }
    if (text.indexOf('\0') >= 0) {
      throw new IllegalArgumentException(
          "The " + name + " contains a NUL character, which PostgreSQL can't store.");
    }
  }

  /**
   * A key as callers see it: its partition, hash, topic and group, joined by slashes and encoded
   * for a URL. Only the group, which comes last, can contain a slash itself.
   */
  @SuppressWarnings("ArrayRecordComponent")
  private record Id(GroupPartition partition, byte[] hash) {

    private static final int HASH_BYTES = 32;

    String format() {
      var text =
          String.join(
              "/",
              Integer.toString(partition.partition()),
              HexFormat.of().formatHex(hash),
              partition.topic(),
              partition.group());
      return Base64.getUrlEncoder().withoutPadding().encodeToString(text.getBytes(UTF_8));
    }

    /**
     * Accepts only what {@link #format} can return, so that one key never has two ids. The message
     * doesn't repeat the id, and there is no cause, because its message could.
     */
    static Id parse(String text) {
      try {
        var parts = new String(Base64.getUrlDecoder().decode(text), UTF_8).split("/", 4);
        if (parts.length == 4) {
          var partition = new GroupPartition(parts[3], parts[2], Integer.parseInt(parts[0]));
          var id = new Id(partition, HexFormat.of().parseHex(parts[1]));
          if (id.isPossible() && id.format().equals(text)) {
            return id;
          }
        }
      } catch (IllegalArgumentException e) {
        throw malformed();
      }
      throw malformed();
    }

    private boolean isPossible() {
      return partition.partition() >= 0
          && hash.length == HASH_BYTES
          && !partition.topic().isEmpty()
          && !partition.group().isEmpty()
          && partition.topic().indexOf('\0') < 0
          && partition.group().indexOf('\0') < 0;
    }

    private static IllegalArgumentException malformed() {
      return new IllegalArgumentException("The id is not one from ORKA's list of held keys.");
    }

    /** For the store's next page, which only looks at the partition and the hash. */
    OperatorStore.HeldKey asHeldKey() {
      return new OperatorStore.HeldKey(
          partition, hash, null, State.WAITING, 0, 0, Instant.EPOCH, 0, null, null, false);
    }
  }
}
