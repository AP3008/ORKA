# Store holds in the application's PostgreSQL

When an instance dies, another one takes over its partitions and must see the same holds, so they need storage that every instance shares and that survives a crash. ORKA uses the application's own PostgreSQL, in a separate `orka` schema with its own migration history.

## Considered Options

- SQLite or another local file: only one machine can see it, it disappears with a container's disk, and it allows one writer at a time.
- Memory: lost on a crash.
- Redis: shared and fast, but it can lose recent writes in its usual setup, and it is one more system to run.
- Another Kafka topic: needs no database, but finding the oldest event of one key, or skipping one, means building a store on top of it.

## Consequences

- ORKA uses the primary `DataSource`, or one marked `@OrkaDataSource`, which allows a separate database for teams that want one.
- ORKA must never join the handler's transactions. Its queries time out after 5 s. If the server stops answering, the driver ends a silent read after 6 s or the application's shorter timeout. ORKA restores the connection's original timeout before returning it. PostgreSQL also ends a transaction that has been idle for 5 s, or an instance that vanishes halfway would keep its partition locked for hours.
- Kafka's event timestamp is stored as a `bigint`, exactly as it arrived. Kafka allows any 64-bit number there, for example nanoseconds sent by mistake, and `timestamptz` can't store all of them. Such an event could never be held, and its partition would stay stopped.
- `orka.migrate=false` turns off automatic table creation for teams that run the SQL themselves.
- If the database is down, ORKA can't hold anything and the partition waits.
- `core` only knows the interfaces `HoldStore` (owner), `LeaseStore` (workers) and `OperatorStore` (operators), so another database can be added without touching the logic.
