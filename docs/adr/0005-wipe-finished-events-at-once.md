# Wipe finished events at once and keep only their position

Held events contain customer data, but after an event is handled ORKA only needs its position, to recognise it if Kafka delivers it again. The key, its hash, the value, headers, timestamp and its type, leader epoch and error text are wiped in the same transaction that marks the event handled. Once the partition's progress has passed the leftover row, it is deleted when the next event of that partition is stored, because Kafka won't deliver the old one again unless someone starts a replay.

## Consequences

- A handled event's row must never be deleted while it is at or after the partition's progress.
- A skipped event keeps its contents for 7 days (`orka.skipped-retention`) so a mistake can be undone by hand. After that its key, hash, value, headers, timestamp and its type, leader epoch and error text are wiped too. Only its position and the skip record stay: who, when and why. The row is never deleted, or a replay would run the event after all.
