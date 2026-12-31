# Changelog

What changed for users in each version. ORKA uses [semantic versioning](https://semver.org).

## Unreleased

### Added

- With a Micrometer registry, ORKA reports holds, retries and fallbacks by group and topic. Use the maximum across instances for `orka.held.*`, since each reads the same database every 30 seconds. ORKA warns at 80% of the partition limit and when a key needs attention.
- Spring Kafka itself logs malformed `spring_json_header_types` header contents at ERROR even without ORKA. Turn off `org.springframework.kafka.support.JsonKafkaHeaderMapper` if that could expose customer data.
- An event whose `@OrderedRetry` method fails is held in PostgreSQL, and so is every later event with the same key, without running it. Events with other keys carry on.
- ORKA retries held events in the background, in order per key, and lifts the hold when none is left. By default the first retry comes after about 1 s, and the wait doubles up to about 60 s. After 100 failed attempts of one event, its key needs attention and is no longer retried.
- `@OrderedRetry` has the settings `maxAttempts`, `initialDelay`, `maxDelay`, `maxHeldPerPartition` and `workers`, for each listener on its own. Each value can be a placeholder like `${payments.attempts}`, so it can come from `application.yml`. To share settings between listeners, put `@OrderedRetry` on an annotation of your own, which can pass values on with `@AliasFor`. A value that isn't allowed stops the app at startup, and the message names the method, the setting and the value.
- Editors can complete `orka.migrate` and `orka.skipped-retention` in `application.yml`.
- Retries run on 4 threads per listener and instance by default (`workers`), beside the consumer threads. So the method must be safe to run on several threads at once, for different keys, even with a `concurrency` of 1. The same goes for a deserializer that you give Spring as one instance. Deserializers given as a class or a supplier are created per thread.
- Retries stop while the listener is stopped or paused. When the app stops, running retries get about 9 s to finish, so that the app can stop within 10 s. A method that is still running then is interrupted, and its event runs again later.
- A retried event looks the same to the method as the first time.
- The method doesn't get the Kafka `Consumer` in the header `KafkaHeaders.CONSUMER`, neither on the first run nor on a retry.
- A `RecordInterceptor` doesn't run on retries. ORKA logs a warning at startup if a listener has one.
- If ORKA can't load holds or hold an event, for example because PostgreSQL is down or the partition is full (`maxHeldPerPartition`, 10,000 by default), it waits one second before trying again. The method may run again without using up `maxAttempts`. Later events on that partition wait, and other partitions on the same consumer thread may wait too. ORKA logs the start and end of each fallback once.
- ORKA gives PostgreSQL 5 seconds per statement and waits at most 6 seconds for a silent connection to respond, less if the driver already has a shorter timeout. Allow for connection pool waits, handler time and all events in a poll when setting Kafka's `max.poll.interval.ms`.
- An event that can't be read is held too, but not retried: its key needs attention at once, or as soon as ORKA has handled the events that were held before it. Later events with that key wait. That is so if its key or value can't be deserialized, or if Spring can't convert it to the method's parameters, for example because a required header is missing. The same exception thrown by the method itself is retried like any other failure. If an app's `ErrorHandlingDeserializer` returns a replacement value, the method gets that value.
- A deserializer that fails for a passing reason, for example because its schema registry is down, counts as an event that can't be read. Every key that gets an event during such an outage then needs attention, and stays on hold until an operator retries it. `OrkaOperations.retryAll` retries all keys of a group and topic at once.
- The bean `OrkaOperations` lets an operator list held keys, retry one or all of them, and skip a key's oldest event with a name and a reason. Call it from your own admin endpoint and protect that endpoint: ORKA checks no permissions, and the list contains customer keys and error messages.
- The contents of a skipped event are wiped 7 days after the skip, or after the time in `orka.skipped-retention`. Every instance with an `@OrderedRetry` listener does that when it starts and then once an hour.
- After startup, ORKA logs a warning for each group and topic that has held events but no `@OrderedRetry` listener in this app, with the number of held keys. For that, an app without `@OrderedRetry` also connects to its database once. It creates nothing there.
- ORKA replaces the error handler of a listener with `@OrderedRetry`, because it could lose events, and logs a warning at startup if the app had set one.
- An app with a listener setting that `@OrderedRetry` doesn't support refuses to start. The message names the method, the setting and what to do instead.
- ORKA creates its tables in the app's PostgreSQL when an app with an `@OrderedRetry` method starts. They live in their own schema, `orka`, and the app's own Flyway migrations are not touched. PostgreSQL 15 or newer is required.
- Moving a consumer group's progress back runs its events again in order, including those that ORKA had held and handled. Keys that are on hold stay on hold, and their held events run after the older ones. This also works when the app seeks back while it still owns the partition. If the app seeks to the last event Kafka delivered on that partition and ORKA already held and handled it, that event doesn't run again. Held events that are already due can run once more before ORKA notices that progress was moved back. They then run again in their place. Stop the app before you reset the group. While a partition catches up, the limit on held events doesn't apply to it, so it can hold as many more as there are events to run again. Clear held events or check the space in your database before a large reset.
- `@OrkaDataSource` marks the `DataSource` that ORKA uses, for apps with more than one.
- With `orka.migrate=false`, ORKA creates nothing and only checks that its tables exist and are new enough.
