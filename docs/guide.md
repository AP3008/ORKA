# User guide

ORKA puts a customer's events on hold when one of them fails, and retries them in order. Other customers carry on. This page tells you how to set it up, what your code must cope with, and how to run it.

**Nothing is released yet.** Version 0.1.0 will be the first one that you can download.

- [How it works](#how-it-works)
- [Setup](#setup): [dependency](#dependency), [annotation](#annotation), [database](#database), [settings](#settings), [supported versions](#supported-versions), [refused setups](#refused-setups)
- [What your handler must cope with](#what-your-handler-must-cope-with)
- [Running it](#running-it): [metrics](#metrics), [alerts](#alerts), [a key needs attention](#a-key-needs-attention), [after a long outage](#after-a-long-outage), [one busy customer](#one-busy-customer-can-stop-a-partition), [customer data](#customer-data), [replays](#replay-old-events)
- [Drain the holds first](#drain-the-holds-first)

## How it works

Say an event of the customer Sam fails. Sam's key is now **on hold**:

1. ORKA stores the failed event in your PostgreSQL.
2. Sam's later events are stored behind it, without running.
3. Background threads, the **workers**, retry the oldest one. The waits between the attempts grow.
4. Once it succeeds, the others run in order, and the hold ends.
5. If it fails too often, Sam's key **needs attention**. ORKA stops retrying and waits for an **operator**, a person who retries or skips events.

Events with other keys run as usual. An event without a key has no order to protect, so it is held alone and nothing waits for it.

ORKA's promises:

- **Nothing is lost.** An event is handled, is held, or was skipped by an operator, which is recorded.
- **Order per key.** An event doesn't run for the first time while an earlier one with the same key is unfinished.
- **At least once.** An event can run again. ORKA doesn't offer "exactly once". See [what your handler must cope with](#what-your-handler-must-cope-with).

## Setup

### Dependency

```kotlin
implementation("io.github.ap3008:orka-spring-boot-starter:0.1.0")
```

Your app also needs Spring Boot's Kafka and JDBC starters and the PostgreSQL driver. ORKA doesn't bring them.

### Annotation

Add `@OrderedRetry` to a `@KafkaListener` method:

```java
@OrderedRetry
@KafkaListener(topics = "orders", groupId = "shipping")
void handle(Order order) {
  prepareParcel(order);
}
```

An event counts as failed if the method throws. If you catch an exception and return, ORKA takes the event as handled.

### Database

ORKA uses your app's only or primary `DataSource`. It creates its tables when an app with an `@OrderedRetry` listener starts, in a schema of their own, `orka`. Your own tables and Flyway migrations are not touched. Such an app doesn't start if it can't reach the database.

**Another database.** If your app has several, mark the one for ORKA with `@OrkaDataSource`. `defaultCandidate = false` keeps the rest of your app on the `DataSource` it uses now.

```java
@Bean(defaultCandidate = false)
@OrkaDataSource
@ConfigurationProperties("orka-database")
HikariDataSource orkaDataSource() {
  return new HikariDataSource();
}
```

```yaml
orka-database:
  jdbc-url: jdbc:postgresql://orka-db:5432/orka
  username: payments_app
  password: ${ORKA_DB_PASSWORD}
```

**Create the tables yourself.** Do this if your app's database user may not create a schema. Set `orka.migrate=false`, and create the schema:

```sql
create schema orka;
```

Then run the files in `io/github/ap3008/orka/store/postgres/migration` of the `orka-store-postgres` jar, in the order of their versions. Today that is only [`V1__create_tables.sql`](../orka-store-postgres/src/main/resources/io/github/ap3008/orka/store/postgres/migration/V1__create_tables.sql). Last, give your app's user these rights:

```sql
grant usage on schema orka to payments_app;
grant select, insert, update, delete on all tables in schema orka to payments_app;
```

When you update ORKA, run the new files before you start the new version. ORKA checks the tables at startup, and refuses to start if they are missing or too old. Don't switch back to `orka.migrate=true` later: ORKA refuses tables that it didn't create.

**Connection pool.** Each worker uses a connection for a moment: to look for work, to renew its claim and to save a result. None is held while your method runs. Keep the workers of all listeners together well below the size of the pool. To create its tables, ORKA needs 2 connections at once.

### Settings

These belong to one listener. Set them on `@OrderedRetry`:

| Setting | Default | What it does, and what you trade |
| -- | -- | -- |
| `maxAttempts` | `100` | How often one event may fail, its first run included, before its key needs attention. With the default waits, 100 take about 94 minutes. More survive a longer outage without an operator. Fewer tell you sooner about an event that can never succeed. |
| `initialDelay` | `1s` | The wait after the first failure. It doubles each time. A short one helps after a brief failure, but calls a system in trouble more often. Workers look for due events once a second. |
| `maxDelay` | `60s` | The longest wait, at most 365 days. Each wait is also up to 20% shorter or longer, at random. A short one notices sooner that an outage is over, but uses up `maxAttempts` sooner. |
| `maxHeldPerPartition` | `10000` | How many events may be held per partition. At the limit, [the partition stops](#one-busy-customer-can-stop-a-partition). A higher limit survives a longer outage, but needs more space in your database. |
| `workers` | `4` | How many events of this listener can be retried at once, on each instance. More clear many keys faster, but use more connections. |

These are for the whole app, in `application.yml`:

| Setting | Default | What it does, and what you trade |
| -- | -- | -- |
| `orka.migrate` | `true` | Whether ORKA creates and updates its tables. See [Database](#database). |
| `orka.skipped-retention` | `7d` | How long ORKA keeps the contents of an event that an operator skipped. Longer gives you more time to notice a mistake, but keeps customer data for longer. |

The values on the annotation can be placeholders, so that they come from `application.yml`:

```java
@OrderedRetry(maxAttempts = "${refunds.max-attempts}", maxDelay = "5m")
@KafkaListener(topics = "refunds", groupId = "balances")
void handle(Refund refund) {
  payBack(refund);
}
```

```yaml
refunds:
  max-attempts: 200
orka:
  skipped-retention: 3d
```

To share settings between listeners, put `@OrderedRetry` on an annotation of your own. It can pass values on with Spring's `@AliasFor`. A value that isn't allowed stops the app at startup.

### Supported versions

| | Supported |
| -- | -- |
| Java | 21 and newer |
| Spring Boot | 4.2.x |
| Kafka | 4.4 |
| PostgreSQL | 15 to 19 |

### Refused setups

The app doesn't start if a listener with `@OrderedRetry` has one of these. The message names the method and says what to do instead. If the listener is in a lazy bean, creating that bean fails instead.

- A batch listener.
- An acknowledgement mode other than `RECORD` or `BATCH`, or `enable.auto.commit=true`.
- Transactions on the listener container. Setting `spring.kafka.producer.transaction-id-prefix` turns them on too.
- `topicPattern`, `topicPartitions`, or no consumer group.
- A share group, or another container factory that ignores `containerPostProcessor`.
- `@RetryableTopic`, or a `RetryTopicConfiguration` for the same topic.
- An async method: `@Async`, a returned future or Reactor type, or a Kotlin `suspend` function.
- A reply: `@SendTo`, or a returned `Message`.
- A `Consumer` or `Acknowledgment` parameter, or a bean that is `ConsumerSeekAware`.
- `@OrderedRetry` on a `@KafkaHandler` method, or on a method without `@KafkaListener`.
- Two `@OrderedRetry` listeners in one app with the same group and topic.
- A consumer factory other than `DefaultKafkaConsumerFactory` itself. Subclasses are refused too, and so is a container factory that isn't a Spring bean.
- A `containerPostProcessor` of your own.

## What your handler must cope with

### An event can run more than once

This happens, for example, if the app is killed after your method finished but before ORKA or Kafka saved that. It also happens while PostgreSQL is down and ORKA can't hold a failed event.

So give each event an ID where you send it, and store the ID in the same transaction as the effect:

```java
@Transactional(rollbackFor = Exception.class)
@OrderedRetry
@KafkaListener(topics = "payments", groupId = "balances")
public void handle(Payment payment) {
  int added =
      jdbc.update(
          "insert into handled_payment (id) values (?) on conflict do nothing", payment.id());
  if (added == 1) {
    jdbc.update(
        "update balance set cents = cents + ? where customer_id = ?",
        payment.cents(),
        payment.customerId());
  }
}
```

```sql
create table handled_payment (id text primary key);
create table balance (customer_id text primary key, cents bigint not null);
```

The primary key does the work. If the same event runs twice at once, the second insert waits for the first transaction, and then adds nothing. If the method fails, both changes are undone and the retry starts clean. Keep `rollbackFor`: without it, Spring commits when your method throws a checked exception. The ID would then be stored without its effect, and the retry would do nothing. Don't check with a `select` first: two runs could both find nothing.

For an effect outside your database, pass the event ID along if the other system accepts an idempotency key. If not, that effect can happen twice.

### It can run for several customers at the same time

The workers run your method on their own threads, beside the consumer threads. So it must be safe to run on several threads at once, even with a `concurrency` of 1. The same goes for a deserializer that you give Spring as one instance.

### A server that was frozen can finish late runs

A server can freeze for minutes, for example in a long garbage collection pause or while its virtual machine is moved. Another instance then takes over its partitions and events. When the first one wakes up, it doesn't know that yet. It can finish the run it was in, and it can run events of other customers that it had already fetched or still gets before it notices. Those events may run a second time, and late.

No library can prevent this. ORKA's own tables and the group's progress stay correct, but ORKA can't undo what your method did. An event ID as above keeps such a run from counting twice. The same can happen without a freeze, if all events of one poll together take longer than Kafka's `max.poll.interval.ms`.

### A handler that fails halfway repeats its side effects

Each attempt runs the whole method again. If it sends an email and then fails, each attempt sends it again. Do what can fail first, and what can't be undone last.

### Some Spring features behave differently

- **Record interceptors** run when Kafka delivers an event, but not when ORKA retries it. ORKA warns about this at startup. An interceptor that returns another record must keep all headers.
- **Your own error handler is replaced**, and so is a dead letter topic that it writes to. ORKA warns about this at startup.
- **The header `KafkaHeaders.CONSUMER`** is missing, on the first run too.
- **An event that can't be read**, because it can't be deserialized or converted to your method's parameters, isn't retried. Its key needs attention at once, or as soon as the events held before it are done. A schema registry that is down counts as this too.
- **On shutdown**, running retries get about 9 seconds. Then ORKA interrupts them, and the events run again later.

## Running it

### Metrics

ORKA reports these if your app has a Micrometer registry. Each has the tags `group` and `topic`, and none contains a customer's key. Your monitoring system may write the names differently, such as `orka_held_keys` in Prometheus.

| Metric | Type | Meaning |
| -- | -- | -- |
| `orka.held.keys` | Gauge | Keys on hold. The tag `state` is `waiting` or `needs-attention`. |
| `orka.held.events` | Gauge | Events held. |
| `orka.held.oldest.age` | Gauge | Seconds since ORKA stored the oldest held event. |
| `orka.held.limit.used` | Gauge | How full the fullest partition is, from 0 to 1. |
| `orka.holds.started` | Counter | New holds. |
| `orka.hold.duration` | Timer | How long each hold lasted. Its count is the number of holds that ended. |
| `orka.retries` | Counter | Retries. The tag `outcome` is `success` or `failure`. |
| `orka.fallbacks` | Counter | How often a partition had to stop, because ORKA could neither handle nor hold an event. |
| `orka.partitions.blocked` | Gauge | Partitions that are stopped right now on this instance. |

**For `orka.held.*`, use the maximum over all instances, not the sum.** Every instance reads the same numbers from the database, every 30 seconds. They have no value until the first reading, and keep the last one while the database can't be read. Each instance counts the other metrics for itself, so add those up.

### Alerts

| Alert | Condition | What to do |
| -- | -- | -- |
| A key needs attention | The maximum of `orka.held.keys` with `state` = `needs-attention` is above 0 | [Look into it](#a-key-needs-attention). That customer waits until you do. |
| The limit is almost reached | The maximum of `orka.held.limit.used` is above 0.8 | Clear held events before [the partition stops](#one-busy-customer-can-stop-a-partition). |
| A partition is blocked | `orka.partitions.blocked` is above 0 on any instance for more than a minute | Check PostgreSQL and the limit. Every customer on that partition waits. |

Without Micrometer, watch the log. ORKA logs a warning with `needs attention`, `at least 80% of the partition limit` or `could not finish the event`.

ORKA also warns after startup if events are held for a group and topic that have no `@OrderedRetry` listener in this app. That warning can be wrong if the listener is in a child context, or in a lazy bean that doesn't exist yet. For this check, an app without `@OrderedRetry` connects to its database once too. If ORKA's tables aren't there, PostgreSQL logs one `relation "orka.held_key" does not exist` error per start. It is harmless.

### A key needs attention

ORKA gives your app a bean, `OrkaOperations`. Call it from an endpoint or a job of your own:

```java
@Component
class Holds {

  private final OrkaOperations orka;

  Holds(OrkaOperations orka) {
    this.orka = orka;
  }

  List<HeldKey> needingAttention(@Nullable String lastId) {
    return orka.list("balances", "payments", true, lastId, 50);
  }

  void retry(String id) {
    orka.retry(id);
  }

  int retryAll() {
    return orka.retryAll("balances", "payments");
  }

  void skipOldest(String id, long oldestPosition, String operator, String reason) {
    orka.skip(id, oldestPosition, operator, reason);
  }

  boolean nothingIsHeld() {
    return orka.list("balances", "payments", false, null, 1).isEmpty();
  }
}
```

**Protect that endpoint yourself.** ORKA checks no permissions. The list contains customer keys and error messages. Whoever can pass an ID to `retry` or `skip` can reach every group and topic in ORKA's database, so an ID is no permission boundary.

1. List the keys. Each `HeldKey` has its oldest event's position, attempts and last error.
2. Find the cause and fix it, for example by deploying a new version.
3. Call `retry`. The event gets all of its attempts again, and the later ones follow in order.
4. If the event can never succeed, call `skip` with your name and a reason. It will never run, not even in a replay. The key's next event is due at once, so first repair by hand what the skipped event should have done.

ORKA can't undo a skip. Until its contents are wiped, you can still read the event in the table `orka.held_event`.

### After a long outage

If a system that your handler calls is down, more and more keys go on hold, and after about 94 minutes the first ones need attention. Once the system is back:

1. Call `retryAll` for the group and topic. Every held key is due now, also those that need attention.
2. Watch `orka.held.keys` go down.

Don't call it earlier, because the attempts would be used up again. Without it, keys that are still waiting retry by themselves, within about `maxDelay`. Keys that need attention don't.

If PostgreSQL was down, you don't need to do anything. Meanwhile, customers who aren't on hold go on until an event has to be held or a partition is taken over. Then that partition waits, and ORKA tries again every second.

### One busy customer can stop a partition

A partition may hold `maxHeldPerPartition` events. At the limit, the next event that has to be held stops the partition until there is room. **Every customer on that partition waits**, and so may those on other partitions of the same consumer thread. Nothing is lost, as long as Kafka's retention doesn't delete the waiting events from the topic.

One very busy customer on hold can use up the whole limit alone. At 10 events a second, 10,000 events are reached in about 17 minutes, long before the key needs attention. So:

- Choose the limit from your busiest customer: events per second, times the length of the outage you want to survive.
- Alert on `orka.held.limit.used`, and not only on keys that need attention.
- To make room, fix the cause and retry, or skip. A higher limit needs a restart.

### Customer data

ORKA stores the held event as it arrived, in the schema `orka`: its key, value, headers and timestamp, and the class and message of the last error.

| Event | How long its contents stay |
| -- | -- |
| Held | Until it is handled or skipped. There is no time limit, so a key that needs attention keeps its data until an operator acts. |
| Handled | Wiped at once, in the transaction that records the success. Only its position, its number of attempts and two times stay, until ORKA stores a later event of that partition. |
| Skipped | Wiped once `orka.skipped-retention` has passed, within about an hour. Its position, and who skipped it, when and why, stay for good, unless you [recreate the topic](#how-to-drain). So don't write customer data into the reason. |

- Every instance with an `@OrderedRetry` listener wipes old skipped events when it starts, and then once an hour. If only apps without such a listener run, nobody does.
- This covers all groups in the database. If several apps share one, **the shortest `orka.skipped-retention` wins**.
- Your database backups keep what they contain.

**Logs.** ORKA logs groups, topics, positions and exception classes. Exception messages can contain customer data, so they appear only at DEBUG. Spring Kafka itself logs the contents of malformed `spring_json_header_types` headers at ERROR, even without ORKA. If that could expose customer data, turn off the logger `org.springframework.kafka.support.JsonKafkaHeaderMapper`.

### Replay old events

To run old events again, move the group's progress back with Kafka's own tool. Stop every instance of the app first. Look at the result of `--dry-run`, and then run the same command with `--execute`:

```sh
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group balances --topic payments \
  --reset-offsets --to-datetime 2026-12-31T09:00:00.000 --dry-run
```

Start the app again. ORKA notices the replay and logs when it starts and ends:

- Everything from that point on runs again in order, including events that were held and handled. Skipped events don't run.
- Keys on hold stay on hold. Their held events run after the older ones, once the replay of that partition is over. Until then, no held event of that partition is retried or can be skipped.
- Held events that were already due can run once more before ORKA notices the replay. They then run again in their place.
- The limit on held events doesn't apply during a replay. Clear held events or check your database's space before a large one.
- If ORKA has no event stored after the new position, it has nothing to do and logs nothing. The events still run again.
- Don't move progress to exactly the last event that ORKA stored. That looks like a crash, so an event that was already handled is left out. Start at least one event earlier.

If your handler remembers event IDs, a replay changes nothing. To get the effects again, first undo the old ones and delete those IDs.

## Drain the holds first

Make sure that nothing is held before you do one of these:

| Change | What goes wrong if events are held |
| -- | -- |
| Add partitions | Kafka then sends many keys to another partition. ORKA keeps holds per partition, so new events of a held key run ahead of its held ones. |
| Delete and recreate a topic | Positions start again at 0. ORKA takes new events for stored ones with the same position, and doesn't run them. |
| Change the group ID | Holds belong to a group. Nobody retries those of the old one, and the new one runs later events ahead of them. |
| Remove `@OrderedRetry` | Nobody retries the held events, and later events run ahead of them. |

### How to see that nothing is held

Any of these works:

- **SQL**, also while the app is stopped. No rows means that nothing is held:

  ```sql
  select group_id, topic, count(*) as held_keys from orka.held_key group by group_id, topic;
  ```

- **`OrkaOperations`**: `list` with `onlyNeedsAttention` = `false` is empty, as in `nothingIsHeld` [above](#a-key-needs-attention).
- **Metrics**: `orka.held.keys` is 0 for both states. It can be 30 seconds old, or older if the database can't be read, so check again with one of the others.

The tables may change between versions of ORKA, so don't build on them.

### How to drain

1. Before you add partitions or recreate a topic, stop the producers. Kafka doesn't keep a key's order across these changes either, so wait until the group has read everything: `kafka-consumer-groups.sh --describe` shows a lag of 0.
2. Keep the app running until nothing is held. ORKA retries only while the listener runs and isn't paused. [Retry or skip](#a-key-needs-attention) the keys that need attention.
3. Stop every instance.
4. Look again with the SQL above, because an event may have failed in the meantime. If there is a row for your group and topic, start the app and go back to step 2.
5. Make the change, start the app, and then the producers.

**If you recreate a topic, do one more thing in step 5.** ORKA still knows the positions of handled and skipped events. In the new topic, it would leave out the event at the position of a skipped one. So delete what it remembers. The app must be stopped, and nothing may be held. Do this for each group that reads the topic with ORKA:

```sql
delete from orka.held_event
  where group_id = 'balances' and topic = 'payments' and state <> 'HELD';
delete from orka.partition_claim
  where group_id = 'balances' and topic = 'payments';
```

This also deletes the record of who skipped these events, and why. Copy it first if you need it.

**If you change the group ID**, give the new group the progress of the old one before you start the app. Otherwise `auto.offset.reset` decides where it begins.
