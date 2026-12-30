# Workers claim keys with a lease and a token

Held events are retried by background workers on any instance, so healthy customers never wait for a retry. Two workers must never both retry the same key, so a worker claims it with a random token and an expiry time stored in PostgreSQL, and renews it while the handler runs: 4 workers per listener and instance by default (`workers`), a 30 s lease renewed every 10 s, and a check for due keys every second.

## Considered Options

- Retrying on the consumer thread: the handler never runs in parallel, but every healthy key on that thread waits.
- Letting only the partition's owner retry: no leases, but only one instance can clear a partition's backlog.
- A PostgreSQL advisory lock: ties up a database connection for as long as the handler runs.

## Consequences

- The handler can run on several threads at once, for different keys. It must be safe for that, even in an app that uses one consumer thread.
- A retry can run on a different instance than the first attempt, and Spring's record interceptors don't run on retries.
- The workers of a listener share all of its topics and take them in turn, so no topic can keep the others waiting.
- Workers claim nothing while their listener is stopped or paused. A key's round then ends after the event that is running.
- When the application stops, ORKA waits 8.5 s for all running retries together, while Spring stops the listeners. Then it interrupts them and waits at most 0.5 s more, so that the application can stop within 10 s. A retry that ends because of that gives its lease back, and no attempt is counted.
- Each claim, renewal and result takes a connection from the application's pool for one short transaction, and none is held while the handler runs. If the pool is empty, retries wait and healthy events don't. If a renewal waits so long that the lease expires, another worker may run the same event again.
- After a worker dies, its key waits up to 31 s.
- Expiry is always judged by the database clock, never by an instance's clock.
- A worker that lost its lease can still finish the handler call it was in, so that event may run twice. Its result must never be recorded.
- A worker gives up its lease after 100 events in a row for one key, so other keys get a turn.
- Workers use platform threads, because virtual threads can be pinned by `synchronized` code on Java 21.
