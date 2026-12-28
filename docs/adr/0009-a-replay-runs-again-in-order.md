# A replay runs events again, in order

Teams move a consumer group's progress backwards on purpose to run old events again. ORKA skips events it has already stored, so without special handling it would silently leave out every event it had once held. When progress has moved backwards, ORKA forgets the finished events from that point on and lets them run again in order. Events still on hold stay on hold.

## Consequences

- Deleting and recreating a topic while events are held is not supported. Drain the holds first.
