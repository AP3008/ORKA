# Wipe finished events at once and keep only their position

Held events contain customer data, but after an event is handled ORKA only needs its position, to recognise it if Kafka delivers it again. The key, its hash, the value, headers and error text are wiped in the same transaction that marks the event handled. The leftover row is deleted once the partition's progress has passed it, because Kafka won't deliver that event again unless someone starts a replay.

## Consequences

- A handled event's row must never be deleted while it is at or after the partition's progress.
- A skipped event keeps its contents for 7 days (`orka.skipped-retention`) so a mistake can be undone by hand. After that only the skip record stays: who, when and why.
