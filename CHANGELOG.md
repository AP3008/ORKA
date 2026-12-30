# Changelog

What changed for users in each version. ORKA uses [semantic versioning](https://semver.org).

## Unreleased

### Added

- An event whose `@OrderedRetry` method fails is held in PostgreSQL, and so is every later event with the same key, without running it. Events with other keys carry on. **ORKA doesn't retry held events yet**, so they stay in the table `orka.held_event`.
- If ORKA can't hold an event, for example because PostgreSQL is down or the partition already holds 10,000 events, it stops that partition and offers the event again every second. No event is lost. Other partitions on the same consumer thread may have to wait too.
- For now, an event that can't be deserialized stops its partition in the same way, until the app can read it.
- ORKA replaces the error handler of a listener with `@OrderedRetry`, because it could lose events, and logs a warning at startup if the app had set one.
- An app with a listener setting that `@OrderedRetry` doesn't support refuses to start. The message names the method, the setting and what to do instead.
- ORKA creates its tables in the app's PostgreSQL when an app with an `@OrderedRetry` method starts. They live in their own schema, `orka`, and the app's own Flyway migrations are not touched. PostgreSQL 15 or newer is required.
- Moving a consumer group's progress back runs its events again in order, including those that ORKA had held and handled. Keys that are on hold stay on hold, and their older events run before the held ones. Stop the app before you reset the group. While a partition catches up, the limit of 10,000 held events doesn't apply to it, so it can hold as many more as there are events to run again. Clear held events or check the space in your database before a large reset.
- `@OrkaDataSource` marks the `DataSource` that ORKA uses, for apps with more than one.
- With `orka.migrate=false`, ORKA creates nothing and only checks that its tables exist.
