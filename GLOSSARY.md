# ORKA

ORKA stops one customer's failed Kafka event from delaying other customers or being processed out of order. These are the words the project uses for that.

## Language

**Held event**:
An event stored for later because it failed, or because an earlier event with the same key is unfinished.
_Avoid_: Dead letter, parked event, failed event

**Hold**:
The state of a key that has at least one **held event**. While it lasts, every new event for that key becomes a **held event**.
_Avoid_: Block, lock, pause

**Lift**:
To end a **hold**, once no **held event** is left for the key.
_Avoid_: Unlock, release

**Needs attention**:
A **hold** that ORKA no longer retries on its own and that waits for an **operator**.
_Avoid_: Dead, exhausted, parked

**Operator**:
A person who inspects, retries or **skips** held events.
_Avoid_: Admin, user

**Skip**:
An **operator**'s recorded decision that a **held event** will never be handled.
_Avoid_: Discard, drop, ignore

**Handler**:
The application's own method that processes one event.
_Avoid_: Callback, consumer method

**Owner**:
The application instance that Kafka currently assigns a partition to.
_Avoid_: Leader, master

**Worker**:
The background part of ORKA that retries **held events**, on any instance.
_Avoid_: Retrier, poller

**Lease**:
A **worker**'s temporary claim on one held key, which expires unless renewed.
_Avoid_: Lock

**Progress**:
The position Kafka has saved for a consumer group on a partition. Events before it are not delivered again.
_Avoid_: Bookmark, cursor

**Replay**:
Events delivered again because someone moved **progress** backwards on purpose.
_Avoid_: Redelivery, retry

**Fallback**:
ORKA stopping a partition and retrying in place, because an event can be neither handled nor held.
_Avoid_: Circuit breaker, degraded mode
