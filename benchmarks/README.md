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
| `E` | ORKA |

| Size | Customers | Partitions | Warm-up | Measured |
|---|---|---|---|---|
| `smoke` | 100 | 3 | 2 s | 8 s |
| `full` | 10,000 | 12 | 2 min | 5 min |

## Choosing the load

`full` has no load of its own. First find the highest load that A sustains, then give that file to every comparison run, which uses 50% of it and records where it came from:

```sh
./gradlew :benchmarks:run --args='find-maximum full A'
./gradlew :benchmarks:run --args='full E maximum=results/<file of the search>'
```

A maximum from another commit, machine or setup is refused, and so is a worktree with uncommitted changes. `MaximumSearch` says how the search works and when a load counts as sustained.

Every setting in `Settings` can be changed by its name:

```sh
./gradlew :benchmarks:run --args='smoke E failingCustomers=10 failureDelaySeconds=1'
```

## What is measured

- **Delay** runs from the time an event was *scheduled* to be sent, to the end of its first successful run. The schedule is fixed at the start, so a stall can't hide its own cost by holding up the generator.
- Events of the warm-up are counted but aren't in any histogram. An event belongs to the warm-up if it was scheduled in it.
- Failing and healthy customers are measured separately. A failing customer's events are all in the failing group, also those from before and after the failure. The busiest customers fail. The same customers form the group in `A`, so its healthy customers are the same ones.
- `unfinished` events never succeeded before the runner gave up, so their delay is **missing** from the histogram. Never quote a delay without that count. `gaveUp` says that it happened, and `drainLimitSeconds` how long the runner waited.
- `repeats` are successful runs of an event that had already succeeded. They don't change its delay. The run ends once nothing is unfinished, so later repeats aren't counted.
- `generatorBehindMicros` is how late the events were really sent. If it is large, the setup didn't get the planned load.
- The histograms are in HdrHistogram's compressed encoding, as Base64, so several files can be added up.

The generator, the app and ORKA's workers share one JVM, and Kafka and PostgreSQL run on the same machine. That is the same for every setup. PostgreSQL runs with `fsync` on, which Testcontainers would turn off.

ORKA runs with its own default settings, such as the retry delays. They belong to the commit in the file.

Results go to `benchmarks/results`, which git ignores.
