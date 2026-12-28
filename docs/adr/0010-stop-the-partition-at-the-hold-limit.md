# Stop the partition when too many events are held

Held events pile up during a long outage, so each partition may hold at most 10,000 (`maxHeldPerPartition`). At the limit, healthy events still run, but the first event that needs holding stops the consumer thread, which retries every second until there is room. ORKA warns at 80%.

## Considered Options

- No limit: one long outage can fill the application's database.
- Dropping events at the limit: breaks the promise that nothing is lost.
- A limit per key: a key at its limit still can't be dropped or passed, so the partition stops anyway.

## Consequences

- One busy key that stays on hold can use the whole limit and then delay every customer on that consumer thread. Teams must alert on keys that need attention.
