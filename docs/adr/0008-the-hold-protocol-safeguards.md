# The safeguards in the hold protocol

Healthy events never touch the database: only a partition's owner can add a hold, so the owner trusts its in-memory list of held keys. That speed depends on the rules below. Each one looks removable, and removing it loses events or runs them out of order.

| Rule | Without it |
|---|---|
| Storing an event and lifting a hold both lock the key's `held_key` row | An event is stored just as the hold is lifted, and no worker ever reaches it |
| The owner's epoch is checked, and its `partition_claim` row locked, in the same transaction that stores the event | A paused old owner stores an event after the new owner loaded the holds, and later events overtake it |
| Progress is saved up to the failed event before it is held | After a crash, an older event runs after a newer one |
| Events already stored are skipped when Kafka delivers them again | A finished event runs again and its later events do not |

The owner must load a partition's holds before it processes any event from it. If PostgreSQL is down at that moment, the partition waits.
