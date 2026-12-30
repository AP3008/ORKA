package io.github.ap3008.orka.spring;

import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * What an operator can do about held events: list the keys on hold, retry them now, and skip an
 * event. ORKA defines a bean of this type, which a team can call from its own admin endpoint:
 *
 * <pre>{@code
 * @GetMapping("/holds")
 * List<HeldKey> holds(@RequestParam(required = false) String after) {
 *   return orka.list("payments", "transfers", true, after, 50);
 * }
 *
 * @PostMapping("/holds/{id}/retry")
 * void retry(@PathVariable String id) {
 *   orka.retry(id);
 * }
 * }</pre>
 *
 * <p><b>Protect every endpoint that uses this.</b> ORKA checks no permissions, and the list
 * contains customer keys and error texts.
 *
 * <p>It works for every group and topic in ORKA's database, also those that this application has no
 * listener for. So an id is no permission boundary: whoever may call {@link #retry} or {@link
 * #skip} with an id of their choice reaches any key of any group and topic. ORKA only retries an
 * event in an application that is running an {@link OrderedRetry} listener for its group and topic.
 *
 * <p>Every method is safe to call from several threads and has transactions of its own, so a
 * rollback of the caller's transaction undoes nothing. The first call may connect to the database
 * and create ORKA's tables. Every method throws an {@link IllegalStateException} if the database
 * can't be used or fails.
 */
public interface OrkaOperations {

  /**
   * Lists held keys of a group and topic, by partition and then in a fixed order. Never makes a
   * listener or a retry wait.
   *
   * <p>The result contains customer keys and error texts, which may contain customer data too. The
   * caller has to protect it, and must not log it.
   *
   * <p>A key that stays on hold is on exactly one page, even if other holds come and go between two
   * calls.
   *
   * @param group the consumer group
   * @param topic the topic
   * @param onlyNeedsAttention leaves out the keys that ORKA still retries on its own
   * @param after the {@linkplain HeldKey#id() id} of the last key of the page before, even if it is
   *     no longer on hold; or null for the first page
   * @param limit the most keys to return, 1 or more; if there are fewer, this is the last page
   * @return the next page, which is empty if there are no more keys
   * @throws IllegalArgumentException if {@code after} isn't an id from a list of this group and
   *     topic, or the limit is below 1
   */
  List<HeldKey> list(
      String group, String topic, boolean onlyNeedsAttention, @Nullable String after, int limit);

  /**
   * Makes a held key due now, also if it needs attention, and sets the attempts of its oldest held
   * event back to 0. The error of the last failure stays in the list until the event fails again.
   *
   * <p>While the partition is replaying, the key becomes due too, but doesn't run before the replay
   * is over.
   *
   * @param id the {@linkplain HeldKey#id() id} of the key
   * @throws OrkaRefusedException if the key is not on hold (any more), or its oldest held event is
   *     running right now; nothing changed
   * @throws IllegalArgumentException if the id isn't one from the list
   */
  void retry(String id);

  /**
   * Does the same as {@link #retry} for every key of a group and topic that is on hold. Keys that
   * are running right now are left alone.
   *
   * <p>This uses several transactions. If it throws, some keys may be due already. Repeating it is
   * harmless.
   *
   * @param group the consumer group
   * @param topic the topic
   * @return how many keys are due now because of this call
   */
  int retryAll(String group, String topic);

  /**
   * Skips a key's oldest held event: records that it will never be handled, and who decided that,
   * why and when. It never runs again, not even in a replay. The key's next held event is due now,
   * as after {@link #retry}. If there is none, the hold is lifted.
   *
   * <p>The event's contents are wiped once {@code orka.skipped-retention} has passed, 7 days by
   * default. Only an application with an {@link OrderedRetry} listener does that.
   *
   * <p>If the database fails during the call, the caller can't know whether the event is skipped.
   * Repeating the same call never skips another event: if the first one took effect, the second is
   * refused.
   *
   * @param id the {@linkplain HeldKey#id() id} of the key
   * @param position the event's position, from {@link HeldKey#oldestPosition}
   * @param operator the operator's name, kept forever; not blank, and without NUL characters
   * @param reason why the event is skipped, kept forever; the same rules apply
   * @throws OrkaRefusedException if the key is not on hold (any more), the event is running right
   *     now or is not the key's oldest held event (any more), or the partition is replaying;
   *     nothing changed
   * @throws IllegalArgumentException if the id isn't one from the list, or the name or the reason
   *     breaks the rules above; nothing changed
   */
  void skip(String id, long position, String operator, String reason);
}
