# The safeguards in the hold protocol

Healthy events never touch the database: only a partition's owner can add a hold, so the owner trusts its in-memory list of held keys. That speed depends on the rules below. Each one looks removable, and removing it loses events or runs them out of order.

| Rule | Without it |
|---|---|
| Storing an event and lifting a hold both lock the key's `held_key` row | An event is stored just as the hold is lifted, and no worker ever reaches it |
| The owner's epoch is checked, and its `partition_claim` row locked, in the same transaction that stores the event | A paused old owner stores an event after the new owner loaded the holds, and later events overtake it |
| Progress is saved up to an event before that event is stored, every time | After a crash, an older event runs after a newer one, and a replay can't be told apart from a crash (ADR 0009) |
| Events already stored are skipped when Kafka delivers them again | After a crash, a handled event runs once more. After a crash or a replay, an event that an operator skipped runs after all |
| The owner adds a key to its list before it stores the hold | The hold is stored but the answer is lost. The owner doesn't know about it and runs a later event of that key |
| An owner's call waits until its earlier calls have taken effect or can't any more, or it fails. In PostgreSQL the owner locks `partition_claim` with `for update`, not `for share` | A call the owner gave up on commits late. Its hold appears after the owner was told there is none, and later events overtake it |

The owner must load a partition's holds before it processes any event from it. If PostgreSQL is down at that moment, the partition waits.

Progress is saved before every stored event, so after a crash at most one stored event can be delivered again: the one at the saved progress. Not skipping it would repeat it in order, which at-least-once delivery allows. The rule stays because a skipped event must never run, and because a replay is detected from the same stored positions (ADR 0009).

## Consequences

- Some of these failures are rare. In a throwaway simulation, switching off one rule failed in as few as 5 of 3,000 random runs, so each rule needs a test that forces the exact timing. Random runs alone prove nothing.
- The last two rules came from building the owner's half. In another throwaway simulation, adding the key only after the store answered broke the order in 7,923 of 300,000 random runs.
- Workers never lock `partition_claim`, not even with `for share`. A steady stream of shared locks overtakes an owner that waits `for update`, until its call times out. It would also hide a missing `held_key` lock: with both locks, the test for the first rule can't fail.
