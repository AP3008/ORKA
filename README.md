# ORKA

ORKA is a Java library, packaged as a Spring Boot starter. It stops one customer's failed Kafka event from delaying other customers or being processed out of order.

**Nothing is released yet.** The project is being built, and there is no usable version.

The [user guide](docs/guide.md) explains how to set ORKA up, what your code must cope with, and how to run it.

## Build

You need a JDK 25, and Docker running for the tests that use Kafka or PostgreSQL. The library itself will run on Java 21 and newer.

```sh
./gradlew build
```

## Checks

This checks formatting, common mistakes and possible null errors, and runs all tests that don't need Kafka. Some of them start PostgreSQL, so Docker must be running:

```sh
./gradlew check
```

The tests that need Kafka are separate:

```sh
./gradlew integrationTest
```

The slow tests run only on GitHub, in the `Full suite` workflow, which is started by hand: a million random runs, Java 21, PostgreSQL 15 and 19, and mutation testing.

This fixes the formatting:

```sh
./gradlew spotlessApply
```

## Start Kafka and PostgreSQL

You need Docker. This waits until both services are ready:

```sh
docker compose up -d --wait
```

| Service | Address | Login |
| -- | -- | -- |
| Kafka | `localhost:9092` | none |
| PostgreSQL | `localhost:5432`, database `orka` | `orka` / `orka` |

Stop them and delete their data with `docker compose down -v`.

## Use it in an app

[`sample/`](sample/README.md) is a small app that uses ORKA as a published library. Three commands run it.

## License

[Apache 2.0](LICENSE)
