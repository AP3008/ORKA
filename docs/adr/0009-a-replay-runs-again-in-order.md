# A replay runs events again, in order

Teams move a consumer group's progress backwards on purpose to run old events again. ORKA skips events it has already stored, so without special handling it would silently leave out every event it had once held. ORKA therefore detects a replay and runs everything from that point again in order, while events still on hold stay on hold.

## How it works

- **Detecting it:** a new owner first raises the partition's epoch, and only then reads the saved progress. Every earlier store call has taken effect by then or never will, and each one saved progress before it stored its event (ADR 0008). So an event stored past that progress can only mean that someone moved progress back. No extra bookkeeping is needed.
- **Seeking back while still the owner:** each consumer thread remembers the last position offered on each partition, even if the event failed. A lower position makes the listener discard the owner before taking over again. If the takeover fails, the next attempt still needs a new owner.
- **Forgetting:** handled events at or after the new progress are deleted so they run again. Skipped events stay skipped.
- **Pausing:** the partition is marked as replaying up to its highest stored event. Until the owner passes that point, workers claim none of its keys. Otherwise a held event could run before the older events being replayed.
- **Taking leases away:** the takeover also ends every lease of the partition. A retry that was running then is not recorded, even if it reports back after the replay is over, and its event runs again in its place.
- **Ending:** when the owner has processed the event at or past that point, it saves progress up to that event, and then clears the mark. A new owner also clears it if the progress is already past it.
- **Logging it:** ORKA logs one INFO line when it sets the mark and one when the mark is cleared, with group, topic, partition and position. A takeover returns the mark as it was before, so an owner that only goes on with a replay, after a crash or a rebalance, logs no second start. The two lines can come from different instances.

## Why these steps

- **Progress is read after the epoch is raised.** At first both were one step, with progress read before it. An instance could read it, freeze, and take over with the old value after the real owner had moved on. The mark it set was never cleared, because the real owner makes no store call for healthy events. Random runs found this.
- **An event before the saved progress must be saved as progress first.** Kafka can deliver from an earlier position than the saved one, if the app moved the consumer back. But an instance that froze also still has old events in memory. So the starter saves the event's position before it takes over from it, also if the group has no saved progress yet. Kafka refuses that from a consumer that has lost its partition. Tested on Kafka 4.4.0 with both group protocols.
- **Progress is saved before the mark is cleared.** This proves that the instance still has the partition, so one that lost it can't end the real owner's replay. It also puts progress at the highest stored event, so another takeover can't find the same replay again.
- **Leases are taken away, instead of only checking the mark when a result arrives.** A retry can finish during the replay and report back after it ended. The mark is gone by then, and its event would be recorded as handled although older events ran after it.
- **The keys are locked.** Workers don't lock `partition_claim` (ADR 0008). So a takeover that finds a replay locks the partition's `held_key` rows after it has set the mark, always in the same order, and changes `held_event` only then. A worker that claims a key looks at the mark again after it has locked the key, and a skip looks at it only then. Both orders of each race are forced in `StoreRaceTest`, together with versions that leave the lock or the second look out.

## Consequences

- Every held event costs one extra progress save in Kafka, and so does the end of a replay. Healthy events cost nothing.
- Deleting and recreating a topic while events are held is not supported. Drain the holds first. Then delete the rows of handled and skipped events too, or the new topic's event at the position of a skipped one never runs. The user guide has the SQL.
- The start and end lines are about ORKA's part of a replay. It normally ends at the highest stored event, which can be before the position the group had reached. If no event is stored past the new progress, everything runs again without ORKA's help, and it logs nothing.
- If progress is moved back again before a replay is over, that counts as the same replay, with no second start line. A line can be missing if the instance dies, or the store's answer is lost, right after the mark was changed.
- Moving progress back to exactly the highest stored event looks like a crash. If that event was handled, it is skipped, and the later ones run again.
- Seeking to exactly the last position offered looks like the fallback. The owner stays in place and an event already stored can be left out.
- In the starter, a partition is taken over when its first event arrives. A mark that a new owner has to clear stays until then.
- Workers start before that first event arrives. So held events that are due can run once more before the replay is noticed, possibly several of a key, in order. They then run again in their place.
- If the highest stored event never arrives again, for example because the topic is compacted, the next event after it ends the replay. Until one arrives, the held keys of that partition stay paused.
- The randomized test moves progress back too, and lets instances wake up with old progress and old events.
