# File holds under consumer group and topic

Holds are stored per consumer group, topic and partition, the same way Kafka stores progress. Spring's listener ID looked like the natural choice, but unnamed listeners get IDs by position (`#0`, `#1`), so adding a listener to the code could leave a customer's held events with no worker.

## Consequences

- Two ORKA listeners on the same group and topic are refused at startup.
- Keys are indexed by their SHA-256 hash, because PostgreSQL can't index values above about 2,700 bytes and a longer key could otherwise never be held.
