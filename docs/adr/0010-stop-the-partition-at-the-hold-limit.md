# Stop the partition when too many events are held

Held events pile up during a long outage, so each partition may hold only a limited number: 10,000 by default, set per listener with `maxHeldPerPartition`. At the limit, healthy events still run, but the first event that needs holding stops the consumer thread, which waits one second after each failure before trying again. Kafka is polled between tries. ORKA warns at 80%.

While a partition is replaying (ADR 0009), the limit doesn't apply. Workers pause until the replay is over, so a full partition could never make room, and the replay would stop for good. Afterwards the normal limit applies again at once, also if the partition is still above it. The warning at 80% works as always.

## Considered Options

- No limit: one long outage can fill the application's database.
- Dropping events at the limit: breaks the promise that nothing is lost.
- A limit per key: a key at its limit still can't be dropped or passed, so the partition stops anyway.

For a replay on a full partition:

- Keeping the limit: the replay can stop for good.
- A second, higher limit: the same deadlock, only later.
- A dead letter topic for the overflow: a second store that must be kept in order and safe in a crash.
- Letting workers run during a replay: held events would run before the older ones being replayed.
- Dropping the held events when a replay starts: a compacted topic may no longer have them.

## Consequences

- One busy key that stays on hold can use the whole limit and then delay every customer on that consumer thread. Teams must alert on keys that need attention.
- A replay can store more than the limit: at most the number of events replayed on that partition comes on top. Before a large replay, clear the held events or check that the database has room.
