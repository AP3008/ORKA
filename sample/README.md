# ORKA sample

A small Spring Boot app that uses ORKA as a published library, the way your own app would. It is a Gradle build of its own and shares nothing with the build around it.

Sam's deposit fails twice and then works. His withdrawal waits for it. Priya's deposit was sent after Sam's, to the same partition, and isn't delayed.

## Run it

**ORKA isn't released yet**, so the first command builds it and puts it into your local Maven repository. For that you need a JDK 25. The sample itself needs a JDK 21 and Docker.

From the root of this repository:

```sh
./gradlew publishToMavenLocal
docker compose -f sample/compose.yaml up -d --wait
./gradlew -p sample bootRun
```

The app sends the three events itself when it starts. After a few seconds, its log ends with these lines, here without the time and thread:

```
Partition 0, offset 0: Sam's deposit failed
ORKA held the event at offset 0 of GroupPartition[group=deposits, topic=accounts, partition=0] because of java.lang.IllegalStateException.
Partition 0, offset 1: Priya's deposit worked
Partition 0, offset 0: Sam's deposit failed
Partition 0, offset 0: Sam's deposit worked
Partition 0, offset 2: Sam's withdrawal worked
```

Each further start sends three new events, so the offsets go up. Stop the app with Ctrl+C. Stop Kafka and PostgreSQL and delete their data with `docker compose -f sample/compose.yaml down -v`. They use the ports 19092 and 15432, so they can run beside those of the main project.

`./gradlew -p sample test` checks the same story. It starts its own Kafka and PostgreSQL. After a change to ORKA, run `./gradlew publishToMavenLocal` again first. Otherwise the sample still uses the old one.

## What an app needs

These are all the dependencies of the app, from [`build.gradle.kts`](build.gradle.kts):

| Dependency | Why |
| -- | -- |
| `io.github.ap3008:orka-spring-boot-starter` | ORKA |
| `org.springframework.boot:spring-boot-starter-kafka` | ORKA doesn't bring Spring Kafka |
| `org.springframework.boot:spring-boot-starter-jdbc` | ORKA doesn't bring a `DataSource` |
| `org.postgresql:postgresql` | ORKA doesn't bring the PostgreSQL driver |

Spring Boot's dependency management sets the versions of the last three. Beyond that, the app needs:

- `@OrderedRetry` next to `@KafkaListener`, as in [`AccountListener`](src/main/java/com/example/deposits/AccountListener.java)
- `spring.datasource.*` for a PostgreSQL 15 or newer, where ORKA creates its tables
- the usual settings of Spring Kafka: the address, a consumer group, and here `auto-offset-reset=earliest`, so that a new group also gets the events sent before it joined

ORKA needs no settings of its own.

## Where ORKA comes from

Two values in [`gradle.properties`](gradle.properties) decide it:

- `orkaVersion`: the version
- `orkaRepository`: `mavenLocal` or `mavenCentral`

ORKA's own artifacts come only from that repository. Every other dependency of the app comes from Maven Central.
