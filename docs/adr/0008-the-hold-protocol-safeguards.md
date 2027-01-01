# The safeguards in the hold protocol

Healthy events never touch the database: only a partition's owner can add a hold, so the owner trusts its in-memory list of held keys. That speed depends on the rules below. Each one looks removable, and removing it loses events or runs them out of order.

| Rule | Without it |
|---|---|
| Storing an event and lifting a hold both lock the key's `held_key` row | An event is stored just as the hold is lifted, and no worker ever reaches it |
| The owner's epoch is checked, and its `partition_claim` row locked, in the same transaction that stores the event | A paused old owner stores an event after the new owner loaded the holds, and later events overtake it |
| Progress is saved up to an event before that event is stored, every time | After a crash, the stored event is past the progress. That looks like a replay (ADR 0009), and handled events run again for no reason |
| A new owner reads the saved progress only after it has raised the epoch | An instance that froze between the two takes its old progress for a replay. The real owner doesn't know, so nobody ends it, and no worker claims a key of the partition again |
| Events already stored are skipped when Kafka delivers them again | After a crash, a handled event runs once more. After a crash or a replay, an event that an operator skipped runs after all |
| The owner adds a key to its list before it stores the hold | The hold is stored but the answer is lost. The owner doesn't know about it and runs a later event of that key |
| An owner's call waits until its earlier calls have taken effect or can't any more, or it fails. In PostgreSQL the owner locks `partition_claim` with `for update`, not `for share` | A call the owner gave up on commits late. Its hold appears after the owner was told there is none, and later events overtake it |

If the driver gives up waiting for a commit, the transaction still holds the `partition_claim` lock until it commits or rolls back, so the next owner call waits or fails.

The owner must load a partition's holds before it processes any event from it. If PostgreSQL is down at that moment, the partition waits.

Progress is saved before every stored event, so after a crash at most one stored event can be delivered again: the one at the saved progress. Not skipping it would repeat it in order, which at-least-once delivery allows. The rule stays because a skipped event must never run, and because a replay is detected from the same stored positions (ADR 0009).

## Consequences

- Some of these failures are rare. In a throwaway simulation, switching off one rule failed in as few as 5 of 3,000 random runs, so each rule needs a test that forces the exact timing. Random runs alone prove nothing.
- The last two rules came from building the owner's half. In another throwaway simulation, adding the key only after the store answered broke the order in 7,923 of 300,000 random runs.
- Taking over a partition is two transactions: one raises the epoch, one loads the holds. Kafka is asked for the progress in between, so no database lock waits for Kafka.
- Workers never lock `partition_claim`, not even with `for share`. A steady stream of shared locks overtakes an owner that waits `for update`, until its call times out. It would also hide a missing `held_key` lock: with both locks, the test for the first rule can't fail.
- An owner that was frozen or stuck until it lost its partition notices that only when it polls or saves progress, because healthy events never touch the database. Until then it may finish the run it was in and also run healthy events. None of that changes the progress, or a hold or held event. How many depends on the acknowledgement mode. With `BATCH`, Spring's default, the rest of the batch it had polled runs too. With `RECORD`, progress is saved after each event, so only the run it was in does. In a throwaway test on real Kafka with five fetched events and a handler stuck for too long, all five ran late with `BATCH` and one with `RECORD`. An instance that wakes up between two polls can also still fetch and run events that arrived while it was frozen, which was seen once with `BATCH`.
- An instance that was assigned a partition but had no event from it yet can freeze, lose the partition, wake up and still fetch an event. It then raises the epoch before Kafka refuses its progress. In a throwaway test that happened in 3 of 3 runs, and no event ran late. From reading the code, not tested: the worst case is that one event runs again, in order, and nothing is lost. That happens if the real owner was about to hold an event. It is told that it lost the partition, takes it over again and gets the same event again.
