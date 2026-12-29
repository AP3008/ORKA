# Changelog

What changed for users in each version. ORKA uses [semantic versioning](https://semver.org).

## Unreleased

### Added

- An app with a listener setting that `@OrderedRetry` doesn't support refuses to start. The message names the method, the setting and what to do instead.
- ORKA creates its tables in the app's PostgreSQL when an app with an `@OrderedRetry` method starts. They live in their own schema, `orka`, and the app's own Flyway migrations are not touched. PostgreSQL 15 or newer is required. ORKA doesn't store events in these tables yet.
- `@OrkaDataSource` marks the `DataSource` that ORKA uses, for apps with more than one.
- With `orka.migrate=false`, ORKA creates nothing and only checks that its tables exist.
