# Changelog

What changed for users in each version. ORKA uses [semantic versioning](https://semver.org).

## Unreleased

### Added

- An event whose `@OrderedRetry` method fails is stored in PostgreSQL, and so is every later event with the same key, without running it. Events with other keys carry on. **ORKA doesn't retry stored events yet**, so they stay in the table `orka.held_event`.
- If ORKA can't store an event, for example because PostgreSQL is down, it stops that consumer thread and offers the event again every second. No event is skipped.
- For now, an event that can't be deserialized stops its consumer thread in the same way, until the app can read it.
- ORKA replaces the error handler of a listener with `@OrderedRetry`, because it could skip events, and logs a warning at startup if the app had set one.
- An app with a listener setting that `@OrderedRetry` doesn't support refuses to start. The message names the method, the setting and what to do instead.
- ORKA creates its tables in the app's PostgreSQL when an app with an `@OrderedRetry` method starts. They live in their own schema, `orka`, and the app's own Flyway migrations are not touched. PostgreSQL 15 or newer is required.
- `@OrkaDataSource` marks the `DataSource` that ORKA uses, for apps with more than one.
- With `orka.migrate=false`, ORKA creates nothing and only checks that its tables exist.
