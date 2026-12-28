# Workers claim keys with a lease and a token

Two instances must never both retry the same key, so a worker claims it with a random token and an expiry time stored in PostgreSQL, and renews it while the handler runs. A PostgreSQL advisory lock would do the same job, but it ties up a database connection for as long as the handler runs.

## Consequences

- Expiry is always judged by the database clock, never by an instance's clock.
- A worker that lost its lease can still finish the handler call it was in, so that event may run twice. Its result must never be recorded.
