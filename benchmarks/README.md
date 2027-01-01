# Benchmarks

One run sends generated traffic to one setup and writes one JSON file with everything it measured. You need a JDK 25, and Docker running. Every run starts its own Kafka and PostgreSQL.

```sh
./gradlew :benchmarks:run --args='smoke A'
./gradlew :benchmarks:run --args='smoke E'
```

**Only `smoke` belongs on a laptop.** It takes 10 seconds and checks that the code works. Its numbers say nothing about ORKA.

| Setup | What it is |
|---|---|
| `A` | A plain listener with nothing failing: `failureSeconds` is always 0 |
| `B-growing` | Spring's blocking retry with ORKA's growing delays |
| `B-fixed` | Spring's blocking retry every second |
| `C` | Spring's default error handling, unchanged |
| `D` | Spring's retry topics (`@RetryableTopic`) |
| `E` | ORKA |

| Size | Customers | Partitions | Warm-up | Measured |
|---|---|---|---|---|
| `smoke` | 100 | 3 | 2 s | 8 s |
| `trial` | 10,000 | 12 | 1 min | 2 min |
| `full` | 10,000 | 12 | 2 min | 5 min |

## Running everything on a rented server

One script runs B1 to B6 in `full`. It takes about **46 hours**, and up to 141 if every run needed its whole drain limit, which none did in the trials. So rent the server for two days or more.

1. Rent a server with Ubuntu 24.04, 8 dedicated CPUs or more, 16 GB of memory or more and 40 GB of free disk space, for example a Hetzner CCX33. Use it for nothing else.
2. Choose the commit and copy its full id, for example with `git rev-parse origin/main`. It must be on GitHub.
3. Connect with `ssh root@<address>` and run these two commands, with the id in both places:

   ```sh
   curl -fsSLO https://raw.githubusercontent.com/AP3008/ORKA/<commit>/benchmarks/server.sh
   bash server.sh <commit>
   ```

4. After a few minutes of checks and installing, it prints the expected time and then every run as it starts. From then on you can close the connection: the benchmarks go on. If it drops before that, run the command again. **To see the progress again, connect and run `bash server.sh <commit>` again.**
5. At the end, the same command prints the `scp` command that downloads the archive. Run that one on your own computer.
6. Check that the archive opens. Then **delete the server**, or you keep paying for it.

`bash server.sh <commit> smoke` does the same with the smallest size, in under an hour. It shows that everything works on the server, and its numbers mean nothing.

**What the script does.** It refuses a machine with fewer than 8 CPUs (2 in `smoke`), too little memory or disk space, or other work running. Other work means a running container, or 10% or more of all CPU time in use over 10 seconds. It installs Git, Docker and OpenJDK 25 from Ubuntu's own packages if they are missing, and clones this repository at the commit into `/opt/orka-benchmarks/<commit>`. It refuses a clone with changed files. It lets Docker open ports only on `127.0.0.1`, because the server is on the internet and the passwords of the test databases are known. A firewall of your provider that allows only SSH is a good second lock. Then it starts a systemd service called `orka-benchmarks`. However that ends, systemd kills all of its processes and removes their containers. It turns off Ubuntu's automatic updates until the next reboot, because they could restart Docker during a run. The runs are those of `./gradlew :benchmarks:run --args='full all'`: A's maximum once, for everything, then B1-B2 (instant failures, then failures after 1 s), B3, B4, B6 and last B5 (both kinds of failure), which is over half of the time.

**If it stops**, for example after a reboot, run the same command again. It continues with the missing runs, and the expected time covers only those. A run that was cut short starts from its beginning, and a finished one is never repeated. To stop it yourself: `systemctl stop orka-benchmarks`. Two runs of B3 that belong together are then not measured back to back, if it stopped between them. `log.txt` shows this: every start has a line with the number of missing runs, and every run has the time it started. After a reboot into another kernel, A's maximum counts as one from another machine, and every run is refused. Boot the earlier kernel, or rename `all-full` and start over. To avoid this, the script asks for a reboot before the first start if Ubuntu waits for one.

**If a run fails**, for example because ORKA lost an event, everything stops. The files of that run are in the folder `failed`, and nothing starts as long as that folder is there. Only a run that failed before it had any result has no such folder, and the next start repeats it. Look at them first: such a result belongs in the report. To repeat the run all the same, rename the folder, for example to `failed-1`, so that it stays in the archive.

**The archive** has the folder `all-full` with one folder for each scenario, the search for A's maximum and `log.txt`. It is also made when a run failed, with everything so far. It has the type of CPU, but not the address or name of the server. To write a report again, unpack the archive into `benchmarks/results` of a clone:

```sh
./gradlew :benchmarks:run --args='report results/all-full/B1-B2-0'
./gradlew :benchmarks:run --args='report B3 results/all-full/B3'
```

`B1-B2-1`, `B4`, `B5-0`, `B5-1` and `B6` work the same way. The last digit is `failureDelaySeconds`.

**The settings** of `full` are in the table above. For the rest, see [choosing the load](#choosing-the-load), [how each setup is set](#how-each-setup-is-set) and the section of each scenario.

These are the defaults of `full`. B1-B2 also runs with rank 100. B3, B4 and B5 change the customers that fail and some of the times, as their sections say, and every result file has the values of its own run. B6 has settings of its own.

| Setting | `full` | Meaning |
|---|---|---|
| `customers`, `partitions` | 10,000, 12 | How many customers there are, and the partitions they share |
| `consumerThreads`, `connectionPool` | 12, 20 | The app's consumer threads, and the most database connections it can have |
| `eventsPerSecond` | 50% of A's maximum | The load, the same for every setup |
| `warmUpSeconds`, `measuredSeconds` | 120, 300 | Traffic before the measurement, and during it |
| `firstFailingCustomer`, `failingCustomers` | 1 and 1 | The rank by traffic of the first customer that fails, and how many fail |
| `failureStartSeconds`, `failureSeconds` | 60, 60 | When the failure starts after the warm-up, and how long it lasts |
| `failureDelaySeconds` | 0 or 1 | How long a run takes before it fails |
| `failUntilHeld` | 0 | In B4, how many held events end the failure |
| `drainLimitSeconds` | 900 | How long the runner waits for unfinished events after the last one was sent |
| `seed` | 1 | Decides the traffic, so it is the same in every run |

## Comparing delay and order (B1 and B2)

Start **benchmarks** in GitHub Actions. Choose B1-B2, size `trial`, the space-separated setups and the delay before a failure (0 or 1 second). This is a **trial run on a shared machine, not a headline result**. The job finds A's maximum once. Each of three rounds runs all selected setups in sequence with rank 1, then all with rank 100. Rank 100 is close to the median **event** by customer rank under the Zipf distribution. The middle customer by rank would get very few events. A measures the same groups without failing. The other setups fail for 60 seconds starting 30 seconds into measurement, leaving 30 seconds for recovery and up to 600 seconds to drain for every setup.

On a dedicated machine, with a clean checkout, `full` runs five rounds (failure starts 60 seconds into measurement, with up to 900 seconds to drain after sending):

```sh
./gradlew :benchmarks:run --args='full B1-B2 failureDelaySeconds=0 A B-growing B-fixed C D E'
```

The raw files, `report.md` and `report.svg` go to a new folder, `benchmarks/results/<time>-<size>-B1-B2`, with the search under `search`. To write the report again: `./gradlew :benchmarks:run --args='report results/<folder>'`. `smoke` only checks that everything works.

For each run take p50, p99 and maximum from its healthy histogram and divide each count by all measured events sent (both groups), scaled to one million. For each column show the median of those run values and the smallest and largest. With an even number of runs the median is the mean of the two middle values. This gives each run equal weight. The chart shows median healthy p99 with its range. Round delays to tenths of a millisecond and counts per million to whole numbers after aggregation. A positive value that would round to zero is shown as less than the smallest displayed unit. Keep both ranks together and check the ranges for unfinished events before interpreting delays.

### When the busiest customer fails

In [both trials on `50e652e`](https://github.com/AP3008/ORKA/actions/runs/52919009341), ORKA reached the 10,000-event limit in every run with the busiest customer failing. The next event that needs holding [stops that partition](../docs/adr/0010-stop-the-partition-at-the-hold-limit.md). Healthy customers there waited longer than with either Spring blocking retry. With the medium-traffic customer failing, E had lower healthy p99 than both blocking retries.

Each job was a **trial run on a shared machine, not a headline result**. The table shows median healthy p99 in milliseconds across three runs and the largest sampled hold count. B-growing, B-fixed and E all had zero dropped, unfinished, out-of-order and repeated events. The two-second samples measure held events, not stop durations, and can miss brief peaks. The linked reports include ranges and all six setups.

| Failure | Events/s | Rank | B-growing | B-fixed | E | E peak held |
|---|---:|---:|---:|---:|---:|---:|
| [Instant](https://github.com/AP3008/ORKA/actions/runs/52919009341/artifacts/18319040365) | 6,250 | 1 | 48,955.4 | 46,137.3 | 140,640.3 | 10,000 |
| [Instant](https://github.com/AP3008/ORKA/actions/runs/52919009341/artifacts/18319040365) | 6,250 | 100 | 51,183.6 | 48,332.8 | 94.0 | 467 |
| [After 1 s](https://github.com/AP3008/ORKA/actions/runs/52919009341/artifacts/18317353517) | 6,000 | 1 | 54,951.9 | 45,383.7 | 130,089.0 | 10,000 |
| [After 1 s](https://github.com/AP3008/ORKA/actions/runs/52919009341/artifacts/18317353517) | 6,000 | 100 | 57,344.0 | 48,201.7 | 261.4 | 523 |

## What ORKA costs (B3)

Start **benchmarks** in GitHub Actions with scenario B3 and size `trial`. The other inputs don't apply. This is a **trial run on a shared machine, not a headline result**. On a dedicated machine, with a clean checkout:

```sh
./gradlew :benchmarks:run --args='full B3'
```

`smoke B3` takes a few minutes and only checks that everything works. The raw files and `report.md` go to a new folder, `benchmarks/results/<time>-<size>-B3`. To write the report again: `./gradlew :benchmarks:run --args='report B3 results/<folder>'`.

It compares `E` with `A` while nothing fails. Every run is a process of its own with a new Kafka and PostgreSQL. A and E take turns in pairs, in the order A, E, E, A and so on, so that a drift of the machine doesn't always hit the same one. `smoke` has 2 pairs, `trial` 6 and `full` 10, of each of the first two kinds of run:

1. **Throughput while catching up on a backlog.** The listeners start only when Kafka has every event, so the generator is idle. The backlog is what A handles in 150 seconds at its highest sustained load (`smoke`: 50,000 events), and the same for A and E. The throughput is counted after the first fifth of the backlog, until the first partition runs empty. After that, the partition with the busiest customer would decide it alone. The raw file has the length of that window. A run whose window is shorter than a tenth of `measuredSeconds`, which is 24 seconds in `trial`, is refused, and so is one where the generator used more than 1% as much CPU time as the app.
2. **The same load for both**, 50% of A's highest sustained load (`smoke`: 100 events/s), for the delays, CPU time and memory.
3. **Costs per event**, once: one event at a time in a small app of its own, whose handler doesn't use the database.

**Never compare the first number with A's maximum in B1 and B2.** That one is the highest load a setup sustains, with the generator taking its share of the machine. Its search stops at steps of 5%, so it can't tell a loss of 2.9% from one of 5%. While catching up, polls are full, so Spring saves progress less often per event.

The lost throughput is (A − E) / A for each pair, and the verdict uses the median of the pairs, unrounded: up to 3% is "goal met", less than 10% is "above goal", and 10% or more is "stop and rethink". The report shows every pair. It says so when they are further apart than the difference between A and E, and when they don't agree on the verdict.

What the numbers include:

- **The lost throughput depends on the handler.** A and E both run the demo's handler, which inserts one ledger row per event, so the percentage is relative to a handler that costs one database write. With a faster handler, the same work of ORKA is a larger share, so such a team would lose more. The extra CPU time per event (E − A, in microseconds) is the number to look at instead: the handler's own work isn't in it. It is still measured at one load, and it changes with the load.
- **Waiting for PostgreSQL limits the throughput while catching up, not the app.** In the [trial run on `543acd4`](https://github.com/AP3008/ORKA/actions/runs/53001534833), the app used about one of the 4 cores, and each consumer thread spent over 90% of its time without using the CPU, most likely waiting for the handler's insert, the only call that waits for every event. That hides most of what ORKA costs the app. The runs don't record what the rest of the machine did, so they don't show whether PostgreSQL was short of CPU time or of disk speed. It was a trial run on a shared machine, not a headline result.
- **CPU time** and **allocation** are those of the process from the end of the warm-up until the last event is handled, divided by the events. The generator's thread and its Kafka producer's thread are taken out and shown apart. The rest counts as the app's: also threads that have ended, the JIT compiler, the benchmark's own bookkeeping, which is the same for A and E, and garbage collection, which cleans up after the generator too.
- **Heap** is what is left after a full garbage collection, once every event is handled. It includes the generator and the bookkeeping, so the difference in percent looks smaller than it is.
- E's held events aren't sampled every two seconds here, unlike in B1 and B2, because A has no such queries. So `holds.peakHeld` is 0.
- The demo app has **no Micrometer registry**, as in every other benchmark. With one, ORKA also queries the database for its gauges every 30 seconds.
- Per event, only the consumer thread is counted, from the poll that returns the event to the next poll: calls that save progress at the Kafka client, and statements, commits and rollbacks at JDBC. ORKA's workers and the takeover of the partition aren't in it.

## How fast ORKA recovers (B4)

Start **benchmarks** in GitHub Actions with scenario B4 and size `trial`. This is a **trial run on a shared machine, not a headline result**. On a dedicated machine, with a clean checkout:

```sh
./gradlew :benchmarks:run --args='full B4'
```

The raw files and `report.md` go to a new folder, `benchmarks/results/<time>-<size>-B4`. To write the report again: `./gradlew :benchmarks:run --args='report B4 results/<folder>'`. `smoke B4` holds 20 and 100 events and only checks that everything works.

Only `E` runs, at 50% of A's maximum. Customers fail at once until 1,000 or 10,000 events are held (`failUntilHeld`). Then the handler works again, while the traffic of all customers goes on. `trial` repeats the four runs 3 times and `full` 5 times.

- **The recovery starts** when the handler works again, and **ends** when the last hold is lifted in the database, which is a little later than the last successful run. The runner looks every 20 ms. Each raw file has how far apart the looks around the end really were (`precisionMillis`): the recovery is at most that much shorter than shown. These queries take a connection from the app’s pool and a little of the database’s time, in every run of B4.
- **The recovery includes the wait for the next attempt**, up to 72 s after a long failure. `failureMillis` and `longestWaitMillis` say how long the failure lasted and when the last of the held customers was due.
- `heldAtStart` is what was really held when the failure ended, a few more than the aim. `joinedLater` are events that arrived during the recovery and were held behind the older ones of their customer.
- **Which customers:** either customer 10 alone, or the 100 customers from rank 951. Both groups get about 1% of all events, so it takes both about as long to reach the aim, and the retries are about as far apart when the failure ends. Only the shape differs. The busiest customer gets 10%, which would end the failure after seconds.
- **`maxHeldPerPartition` is 50,000 in B4 only**, set with `demo.orka.max-held-per-partition` and recorded under `application` and `holds` in the raw file. With ORKA's default of 10,000, the partition of the one customer would stop, and B4 would measure the fallback.

## Where ORKA stops helping (B5)

Start **benchmarks** in GitHub Actions with scenario B5, size `trial` and the delay before a failure (0 or 1 second). This is a **trial run on a shared machine, not a headline result**. On a dedicated machine, with a clean checkout:

```sh
./gradlew :benchmarks:run --args='full B5 failureDelaySeconds=1'
```

It repeats B1 with 1, 10, 100 and 1,000 failing customers of 10,000, for every setup but `A`, with the failure, the load and the drain of B1. `trial` has 2 rounds, because 3 could take longer than a job may run, and `full` has 5. `smoke` has 1 and 10 of 100 customers. To write the report again: `./gradlew :benchmarks:run --args='report B5 results/<folder>'`.

- **Which customers fail decides the result.** They are consecutive ranks from rank 100, the same for every setup. With 10,000 customers, they get about 0.1%, 1%, 7% and 25% of all events. Rank 100 is B1's medium case, where ORKA helps with one failing customer, so only the number of failing customers changes from there. **The result doesn't hold for any other customers**: the busiest customer alone gets 10% of all events and already makes ORKA worse than blocking retry (see above).
- **ORKA “helps”** if the median healthy p99 of `E` is lower than that of the better of `B-growing` and `B-fixed`, compared before rounding. These two lose no event and run none out of order, as `E`. `C` drops events and `D` runs them out of order, so the report shows them but doesn't compare with them. Healthy events that didn't finish count as the slowest ones in this comparison.
- **From the first number where ORKA doesn't help, it “no longer helps”.** If it helps again with more failing customers, the sentence says so. If too many healthy events didn't finish in any setup to compare them, it says that too.
- **The median (p50) doesn't decide, but it is shown** next to the p99. Where it points the other way, the sentence says so with both pairs of numbers. As in the rest of the report, two medians count as different only if their ranges don't overlap. Unfinished events count as the slowest in both.
- **Every newly failing customer costs at least one failed run on the consumer thread**, with ORKA too. With failures after 1 s, 1,000 customers on 12 threads are about 83 s for each thread. At the hold limit, that run is repeated every second until there is room.
- **How often ORKA reached its hold limit** is how many times a partition stopped there (`holds.fallbacks.atLimit`). A stop ends once there is room for the event that waits, so a full partition can stop many times. ORKA logs one line for each stop, and the runner counts those lines in memory instead of writing them. So it sees short stops, unlike the samples of held events. ORKA names only the first reason of a stop, so one that began for another reason is under `others`, also if it met the limit later. Runs of `E` in B1 and B2 have this number in their raw files too.

### What the trials showed

Healthy delays in seconds, medians of 2 runs on `3ca5b95`, with [instant failures](https://github.com/AP3008/ORKA/actions/runs/53094926150) at 7,750 events/s and [failures after 1 s](https://github.com/AP3008/ORKA/actions/runs/53094928902) at 4,625 events/s. Each was a **trial run on a shared machine, not a headline result**. The better blocking retry was `B-fixed` each time.

| Failure | Failing customers | p99 E | p99 B-fixed | p50 E | p50 B-fixed |
|---|---:|---:|---:|---:|---:|
| Instant | 100 | 0.55 | 59.6 | 0.006 | 17.6 |
| Instant | 1,000 | 68.4 | 59.9 | 0.058 | 18.2 |
| After 1 s | 100 | 9.5 | 59.5 | 0.006 | 15.6 |
| After 1 s | 1,000 | 59.1 | 59.6 | 19.5 | 16.1 |

ORKA clearly helped up to 100 failing customers from rank 100. At 1,000, it was no real help with failures after 1 s: the p99 was under 1% better and the median worse. With instant failures, the median was much lower than with blocking retry, but the p99 was higher.

- **Measured:** no partition stopped at the hold limit in any run, so the limit isn't why ORKA stops helping here. With instant failures it was close, though: the samples found up to 9,978 of 10,000 events held in the fullest partition.
- **Inferred, failures after 1 s:** the consumer threads were busy with first failures. Each run with 1,000 customers had 952 failed runs of 1 s. The 12 consumer threads and ORKA's 4 workers together have time for about 960 in the 60 s that the failure lasts. The samples found at most 198 events held in the fullest partition.
- **Inferred, instant failures:** storing the holds on the consumer thread was the bottleneck. About 1,900 events/s belonged to failing customers. The raw files don't show where the time went, so they don't prove this.

## Whether ORKA survives crashes (B6)

Start **benchmarks** in GitHub Actions with scenario B6 and size `trial`. This is a **trial run on a shared machine, not a headline result**. On a dedicated machine, with a clean checkout:

```sh
./gradlew :benchmarks:run --args='full B6'
```

Two instances of the demo app run with `E`, and then with `D`, each with a new Kafka and PostgreSQL. One of the two is killed with SIGKILL, started again, and after a random wait of less than 5 seconds the next kill follows. `trial` and `full` have 100 kills for each setup, and `smoke` has 2. To write the report again: `./gradlew :benchmarks:run --args='report B6 results/<folder>'`.

- **The seed is always 1**, for both setups. It decides the traffic (20 events/s of 50 customers), which runs fail (1 in 10) and which app is killed after which wait, but not how the two apps interleave.
- **The handler takes 20 ms before its database write and 20 ms after it.** With a handler of 3 ms, hardly any kill would hit a run in progress. At this traffic, each app has a run in progress a bit less than half of the time.
- **An event can have its effect more than once.** `repeats` are successful runs of events that had already succeeded. A run that a kill cut short after its database write (`runsCutAfterEffect`) isn't one of them, but its event runs again too. The report always shows both.
- **`outOfOrder`** are events that started before an earlier event of their customer had succeeded. **`gaps`** are successful runs whose next successful run of the same customer skipped an event. A customer whose last successful run isn't their newest event counts as one more gap. For `D`, the second is mostly the first seen from another side.
- **`lateRuns`** finished after another app had taken over the partition or lease. They don't count as lost, out of order, gaps or repeats. Triggers on ORKA's tables show who took over what and when. `D` doesn't use those tables, so its `lateRuns` is null and none of its runs is left out.
- **`millisUntilFlowing`** is the time from a kill until, on every partition of the main topic, a living app has finished a run that started after the kill. It is mostly the session timeout, which is 6 s here and 45 s by default in Kafka's clients.
- **`D` has 8 attempts**, so at 1 failure in 10 it gives up on about one event in 100 million. An event that it loses here was lost in some other way.
- The settings are under `application`. Unlike in the other scenarios, the connection pool has its default of 10, and the apps log warnings. The events are made up.
- Only the apps are killed. Kafka and PostgreSQL keep running, on the same machine.

`E.json` and `D.json` have the settings, the counts and one entry for each kill. The folders `E` and `D` next to them have the whole history: every event sent, every run, every takeover and the output of the apps. If ORKA loses an event or runs one out of order, or if a run never finishes, the job saves the files of that run and fails, without another run or a report. If an app dies by itself, only the history is saved.

## Choosing the load

`trial` and `full` have no load of their own. First find the highest load that A sustains, then give that file to every comparison run, which uses 50% of it and records where it came from:

```sh
./gradlew :benchmarks:run --args='find-maximum full A'
./gradlew :benchmarks:run --args='full E maximum=results/<file of the search>'
```

A maximum from another commit, machine or setup is refused, and so is a worktree with uncommitted changes. `MaximumSearch` says how the search works and when a load counts as sustained.

Every setting in `Settings` can be changed by its name:

```sh
./gradlew :benchmarks:run --args='smoke E failingCustomers=10 failureDelaySeconds=1'
```

Failures come in two kinds: at once, or after a run of 1 second with `failureDelaySeconds=1`.

## How each setup is set

Every setup gets the same events at the same times, handler, database, partitions and `consumerThreads`, and every one but `A` the same failures. They differ only in how they retry. The values that `B-growing`, `B-fixed` and `D` use are under `application` in the result file, and the app has no other source for them. For ORKA's own values, see the end of this page.

These differ from the defaults for every setup:

| Setting | Value | Default | Reason |
|---|---|---|---|
| `logging.level.root` | `OFF` | `INFO` | Keep event data out of the logs and avoid timing console output. A real app that logs every failure pays for that work. |
| `spring.kafka.listener.concurrency` | `consumerThreads` | 1 | One thread per partition |
| `spring.datasource.hikari.maximum-pool-size` | `connectionPool`, 20 | 10 | More than the 12 consumer threads of `full`, so that they don't wait for a connection. In `D`, more threads than that share it. |
| `spring.kafka.consumer.auto-offset-reset` | `earliest` | `latest` | No event is missed if it is sent before a consumer has a position |

ORKA waits 1 s after the first failure, then doubles the wait up to 60 s, and makes every wait up to 20% shorter or longer at random. Spring has no random part here: its blocking retry could have one, but its retry topics fix their waits when the app starts, so both go without.

**`B-growing` and `B-fixed`** (`demo.blocking-retry.*`)

| Setting | Value | Spring's default | Reason |
|---|---|---|---|
| `max-retries` | 9223372036854775807, which is no limit | 9 | It must outlast the failure, or it would drop events |
| `delay` | 1000 ms | none | ORKA's first delay |
| `multiplier` | 2 in `B-growing`, 1 in `B-fixed` | none | ORKA's growth, or a retry every second. ORKA's growing delays alone could make Spring look worse than a well-tuned app, so both are measured. |
| `max-delay` | 60000 ms | none | ORKA's longest delay. `B-fixed` never reaches it. |
| `every-exception` | `true` | `false` | Spring gives up at once on some exception types. The failures here aren't of those types, so it changes nothing in a run. |

**`C`** sets nothing. Its file has Spring's own constant, `SeekUtils.DEFAULT_BACK_OFF`: 9 retries without a wait, and then the event is dropped. With `failureDelaySeconds=1` those 10 runs take 10 seconds, so a shorter failure, such as the one of `smoke`, drops nothing.

**`D`** (`demo.retry-topic.*`)

| Setting | Value | Spring's default | Reason |
|---|---|---|---|
| `attempts` | 8, and more if `failureSeconds` is above 123 | 3 | It must outlast the failure, or it would drop events. The 7 waits between 8 attempts add up to 123 seconds. |
| `delay` | 1000 ms | 1000 ms | ORKA's first delay |
| `multiplier` | 2 | none | ORKA's growth |
| `max-delay` | 60000 ms | none | ORKA's longest delay |
| `demo.partitions` | the same as the main topic | 1 | One partition per retry topic would be a bottleneck |

A wait in `D` is the shortest possible one: the event also waits for its turn in the retry topic. `D` has the same `consumerThreads` as the others, but for each of its topics: the main topic, one for each different wait, and the one for events that used up their attempts. With 8 attempts that is 9 topics, so 9 times as many consumer threads. `E` has 4 threads of its own for retries. `A`, `B-growing`, `B-fixed` and `C` have none.

The [Parallel Consumer](https://github.com/astubbs/parallel-consumer) is an alternative that isn't measured in 0.1.

## What is measured

- **Delay** runs from the time an event was *scheduled* to be sent, to the end of its first successful run. The schedule is fixed at the start, so a stall can't hide its own cost by holding up the generator.
- Events of the warm-up are counted but aren't in any histogram. An event belongs to the warm-up if it was scheduled in it.
- Failing and healthy customers are measured separately. A failing customer's events are all in the failing group, also those from before and after the failure. The first failing customer is rank `firstFailingCustomer` (default 1, the busiest), followed by consecutive ranks. The same customers form the group in `A`, so its healthy customers are the same ones.
- `dropped` events never succeeded and never will: Kafka's saved progress is past all events, and `A`, `B-growing`, `B-fixed` and `C` keep a failed event nowhere else. The run ends as soon as that is so. If `failedSends` isn't 0, the runner can't be sure of it, waits until it gives up, and counts them as `unfinished`.
- `unfinished` events hadn't succeeded when the runner gave up. In `D` the runner cannot tell lost from slow. `gaveUp` says that it happened, and `drainLimitSeconds` how long the runner waited.
- E samples the number of `HELD` rows in `orka.held_event` by partition every two seconds. `holds.peakHeld` is the largest sample across partitions. Compare it with the listener’s `maxHeldPerPartition`. A short spike can fall between samples.
- If E times out, the runner stops the listeners and workers and counts any successes during shutdown. It checks unfinished offsets, including warm-up, against the held rows and Kafka’s saved progress and end offsets on the fresh topic. Held events count once, even if Kafka could deliver them again. Remaining events at or beyond progress are pending in Kafka. Anything else, including a missing send, counts as lost. The job stops after saving the raw file if E loses an event or runs one out of order.
- The delay of `dropped` and `unfinished` events is **missing** from the histogram. Never quote a delay without those two counts.
- `outOfOrder` events started their first run, successful or not, before an earlier event of the same customer had succeeded. Earlier events that never succeeded are left out of this, or one dropped event would put all later ones of its customer out of order. So the count can be lower than the number of times ORKA's guarantee of order per key is broken: that guarantee doesn't allow a drop either.
- `repeats` are successful runs of an event that had already succeeded. They don't change its delay. The run ends once nothing is unfinished, so later repeats aren't counted.
- `generatorBehindMicros` is how late the events were really sent. If it is large, the setup didn't get the planned load.
- The histograms are in HdrHistogram's compressed encoding, as Base64, so several files can be added up.

The generator, the app and ORKA's workers share one JVM, and Kafka and PostgreSQL run on the same machine. That is the same for every setup. PostgreSQL runs with `fsync` on, which Testcontainers would turn off.

ORKA runs with its own default settings, such as the retry delays, except for the hold limit in B4. They belong to the commit in the file.

Results go to `benchmarks/results`, which git ignores.
