# A replay runs events again, in order

Teams move a consumer group's progress backwards on purpose to run old events again. ORKA skips events it has already stored, so without special handling it would silently leave out every event it had once held. ORKA therefore detects a replay and runs everything from that point again in order, while events still on hold stay on hold.

## How it works

- **Detecting it:** progress is saved before every stored event (ADR 0008), so a stored event past the saved progress can only mean that someone moved it back. No extra bookkeeping is needed.
- **Forgetting:** handled events at or after the new progress are deleted so they run again. Skipped events stay skipped.
- **Pausing:** the partition is marked as replaying up to its highest stored event. Until the owner passes that point, workers claim none of its keys, and a retry that finishes in that time is not recorded as handled. Otherwise a held event could run before the older events being replayed.
- **Ending:** the owner clears the mark when it passes that point, or when it takes over a partition whose progress is already past it.

## Consequences

- Every held event costs one extra progress save in Kafka. Healthy events cost nothing.
- Deleting and recreating a topic while events are held is not supported. Drain the holds first.
- In a throwaway simulation, 3,000 random runs with crashes and replays lost nothing and reordered nothing. One run left a key paused, which led to the second ending rule. That rule has not been simulated.
- Workers don't lock `partition_claim` (ADR 0008). So a takeover that starts a replay must lock the partition's `held_key` rows after marking it as replaying, and a worker must check the mark after locking its `held_key` row. This order has been reasoned through, not tested yet.
