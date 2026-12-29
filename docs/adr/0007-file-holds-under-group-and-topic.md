# File holds under consumer group and topic

Holds are stored per consumer group, topic and partition, the same way Kafka stores progress. Spring's listener ID looked like the natural choice, but unnamed listeners get IDs by position (`#0`, `#1`), so adding a listener to the code could leave a customer's held events with no worker.

## Consequences

- Two ORKA listeners on the same group and topic are refused at startup.
- Keys are indexed by a SHA-256 hash, because PostgreSQL can't index values above about 2,700 bytes and a longer key could otherwise never be held. The hash covers a byte 1 followed by the key. For an event without a key it covers a byte 0 followed by the partition and position, so it never shares a hash with a real key (ADR 0003). Stored holds depend on this format, so it must not change.
