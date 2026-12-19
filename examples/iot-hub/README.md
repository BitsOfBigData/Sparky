# iot-hub

Smart meters emit device metadata and periodic meter readings onto two Kafka topics. `iot-hub` ingests both streams in one Spark Structured Streaming query, maintains a current meter registry and a versioned history of readings in four Delta Lake tables, routes malformed records and runtime parsing failures without stopping the batch, and publishes every new or corrected reading to a downstream Kafka topic.

Because each micro-batch combines Kryo-encoded typed Datasets, window deduplication, conditional historical lookbacks for late readings, executor-side Kafka error producers, and idempotent Delta `MERGE INTO` and `APPEND` writes (`txnAppId` / `txnVersion`), it exercises almost every fixed overhead that makes real Spark streaming suites slow. The project includes two independent test packages: `plain` (30 tests, comparing plain Spark + Docker Kafka against Sparky with your own helpers) and `sparkytestkit` (32 tests on `sparky-testkit`).

## Pipeline

```text
iot-hub  ·  Structured Streaming + foreachBatch  ·  Delta Lake + Kafka

  Kafka "devices"  ──> map(MessageParser.parseMeter)  ──┐ (Kryo IotMessage)
                                                        ├─> union()
  Kafka "readings" ──> map(MessageParser.parseReading) ─┘      │
                                                               v
                  .writeStream.foreachBatch(BatchProcessor.process)
                  (Trigger.AvailableNow in tests; checkpointLocation)
                                       │
       ┌───────────────────────────────┼───────────────────────────────┐
       v                               v                               v
  MeterMessage                   MalformedMessage               ReadingMessage
       │                               │                               │
       v                               │                               v
  latestPer(meterNumber) [shuffle]     │               mapPartitions(ErrorReporter)
       │                               │               ReadingValidation.normalize
       v                               │                 ├─ throw -> [side output]
  [MERGE INTO] meters   [shuffle]      │                 │   Kafka "iot-hub-errors"
  (newest updatedAt;                   │                 v
   txnAppId/txnVersion)                │         left join Delta "meters" [shuffle]
                                       │         ReadingValidation.withRejectionReason
                                       │                 │
                                       │        ┌────────┴────────┐
                                       │        v invalid         v valid
                                       └───> unionByName    latestPer(meter,ts) [shuffle]
                                                │                 │
                                                v                 v
                                         [APPEND] rejected  join "last_reading" [shuffle]
                                         (txnAppId/Ver)     late if ts <= last ts
                                                                  │
                                                       ┌──────────┴──────────┐
                                                       v if late > 0         │
                                            read "readings" [oldest, now]    │
                                            left_semi join meters [shuffle]  │
                                            latestPer(meter, ts)  [shuffle]  │
                                                       └──────────┬──────────┘
                                                                  v
                                                    left join previous [shuffle]
                                                    localCheckpoint(eager = true)
                                                    agg counts         [shuffle]
                                                                  │
                                    ┌─────────────────────────────┼─────────────────┐
                                    v                             v                 v
                         Kafka "readings-versioned"        [APPEND] readings  latestPer [shuffle]
                         (currentVersion/previousVersion;  (txnAppId/Ver)     [MERGE INTO] [shuffle]
                          written before Delta)                               last_reading

legend: [shuffle] stage boundary · [MERGE INTO]/[APPEND] Delta writes
        [side output] error topic sink
```

## What the tests cover

Two independent test packages live under `src/test/scala/com/bitsofbigdata/sparky/iothub/`: `plain` (30 tests, project's own test harness) and `sparkytestkit` (the same 30 tests on `sparky-testkit` plus `DeltaCommitsSpec`, 32 tests total). Each package runs in its own forked JVM.

| Suite | Package | Tests | What it checks |
|---|---|---:|---|
| `DeliverySpec` | `plain` / `sparkytestkit` | 5 | Output JSON (`currentVersion` / `previousVersion`), same-`batchId` idempotent replay, checkpoint restart, empty run no-op, 25 meters × 2 readings |
| `ErrorTopicSpec` | `plain` / `sparkytestkit` | 2 | `1e400` (`Infinity` → `BigDecimal` `NumberFormatException`) routed to `iot-hub-errors` while batch continues; clean batches send no errors |
| `IngestionSpec` | `plain` / `sparkytestkit` | 5 | Both Kafka topics unioned, Kryo `IotMessage` encoding, malformed JSON and missing fields to `rejected`, Kafka timestamp as `ingressTimestamp` |
| `LateReadingSpec` | `plain` / `sparkytestkit` | 7 | Skipping history when no late readings, late correction becomes version 2 with `previousVersion`, duplicate drop, newest `ingressTimestamp` across 4 versions, in-batch dedup, `last_reading` update, scoped history window |
| `MeterSpec` | `plain` / `sparkytestkit` | 4 | Insert new meters, update via `MERGE INTO`, in-batch dedup by `updatedAt`, stale `updatedAt` ignored |
| `ReadingSpec` | `plain` / `sparkytestkit` | 7 | Enrichment from `meters`, unknown meter / negative / missing / future timestamp rejection, multi-rule reasons joined with `"; "`, `last_reading` monotonic advance |
| `DeltaCommitsSpec` | `sparkytestkit` only | 2 | `deltaOperations` and unchanged `deltaVersion` on empty run; `assertSingleStage` on `last_reading` query |

**Total:** 30 tests (`plain`) + 32 tests (`sparkytestkit`) = 62 tests.

## Adopting Sparky

Production code (`src/main/scala`) and the six test specs did not change. Moving the `plain` test harness onto Sparky takes three independent edits (plus adding `sparky-all` as a test dependency):

### 1. The session (required)

Swap `SparkSession.builder()` for `SparkySession.builder()` with a profile.

*File: `examples/iot-hub/src/test/scala/com/bitsofbigdata/sparky/iothub/plain/SparkyIotHubSuite.scala`*

Before (`OriginalIotHubSuite.scala`):

```scala
SparkSession.builder()
  .master("local[*]")
```

After (`SparkyIotHubSuite.scala`):

```scala
SparkySession.builder()
  .profile(SparkyProfiles.patchedEngine(SparkyComponents.DELTA_LAKE))
```

### 2. The Kafka address (optional, removes Docker)

Replace the shared Testcontainers broker address with a fresh per-test in-memory broker.

*File: `examples/iot-hub/src/test/scala/com/bitsofbigdata/sparky/iothub/plain/SparkyIotHubSuite.scala`*

Before (`OriginalIotHubSuite.scala`):

```scala
KafkaTestCluster.bootstrapServers
```

After (`SparkyIotHubSuite.scala`):

```scala
SparkyExtensions.InMemoryKafka.newBroker().bootstrapServers
```

### 3. Kafka clients the tests create (only if they do)

When test helpers build raw `KafkaProducer`, `KafkaConsumer`, or `AdminClient` instances from `Properties`, route them through `InMemoryKafka` instead of `new KafkaProducer(...)`.

*Files: `examples/iot-hub/src/test/scala/com/bitsofbigdata/sparky/iothub/plain/TestKafka.scala`, `ErrorTopic.scala`*

Before:

```scala
new KafkaProducer[Array[Byte], Array[Byte]](props)
AdminClient.create(java.util.Map.of("bootstrap.servers", bootstrapServers))
new KafkaConsumer[String, String](props)
```

After:

```scala
SparkyExtensions.InMemoryKafka.createProducer[Array[Byte], Array[Byte]](props)
SparkyExtensions.InMemoryKafka.broker(bootstrapServers).createAdmin()
SparkyExtensions.InMemoryKafka.createConsumer[String, String](props)
```

The job's own `readStream.format("kafka")` and `write.format("kafka")` reach the in-memory stub through `kafka.bootstrap.servers` unchanged. For parallel execution, `build.sbt` enables `Test / parallelExecution := true`, `Test / testForkedParallel := true`, and `-Xmx6g`, and each test gets its own `spark.newSession()`, unique `appId`/paths, and in-memory Kafka stub.

## Benchmark

All runs are single runs (ScalaTest "Run completed in", compilation excluded, Docker image `apache/kafka-native:4.1.1` pre-pulled where Docker is used).

### Testkit set (engine profile comparison, 2026-11-28, 16-core Linux, JDK 21)

Sequential measurements ran on 28 tests with Kafka in Docker (`kafka.fetch.max.wait.ms=10`); parallel measurements ran on 32 tests with the in-memory Kafka stub.

| Profile | Sequential (28 tests, Docker) | Parallel (32 tests, in-memory) |
|---|---:|---:|
| `stock` | ~5 min | 3 min 40 s |
| `singleNodeConfig` | 1 min 22 s | 43 s |
| `planRewrites` | 1 min 17 s | 40 s |
| `patchedEngine` | 36 s | 14.5 s |

### Plain set (Apple M4 Mac mini, 10 cores, 16 GB, JDK 21, 2026-12-06, 30 tests)

This comparison combines Sparky's `patchedEngine` profile (`DELTA_LAKE`) with replacing the shared Docker Kafka container with per-test in-memory Kafka stubs.

| Setup | Kafka | Sequential | Parallel |
|---|---|---:|---:|
| `OriginalIotHubSuite` (plain Spark) | Docker | 4 min 2 s | 3 min 14 s |
| `SparkyIotHubSuite` (`patchedEngine`) | in-memory | 17 s | 10 s |

### Plain set (16-core Linux, JDK 21, 2026-11-28, 30 tests)

These runs separate the Spark profile speedup (keeping Kafka in Docker) from switching Kafka to the in-memory stub.

| Setup | Kafka | Sequential | Parallel |
|---|---|---:|---:|
| `OriginalIotHubSuite` (plain Spark) | Docker | 5 min 7 s | 3 min 30 s |
| `SparkyIotHubSuite` (`patchedEngine`) | Docker | 40 s | — |
| `SparkyIotHubSuite` (`patchedEngine`) | in-memory | 29 s | 14 s |

## Reproduce

Do not run `sbt` here and in the repository root at the same time (they share Sparky's `target/` directories). Tests need no Docker by default; only `IOT_HUB_SUITE=original` requires Docker.

```bash
cd examples/iot-hub
just test                     # both packages, each in its own forked JVM
just test-plain               # plain set on Sparky (no Docker)
just test-original            # plain set on plain Spark + Docker Kafka (needs Docker)
just test-profile patchedEngine
just run-test-allprofiles     # testkit set across stock, singleNodeConfig, planRewrites, patchedEngine
```

Compare sequential vs parallel on the `plain` set:

```bash
IOT_HUB_SUITE=original IOT_HUB_PARALLEL=false sbt testPlain   # plain Spark, sequential (needs Docker)
IOT_HUB_SUITE=original sbt testPlain                          # plain Spark, parallel (needs Docker)
IOT_HUB_PARALLEL=false sbt testPlain                          # Sparky, sequential
sbt testPlain                                                 # Sparky, parallel
```

To run against Sparky published to `~/.m2` (`sbt publishM2` in the repo root), prefix with `SPARKY=published`.

## Run it in your IDE

In IntelliJ IDEA, open `examples/iot-hub` as its own sbt project and run one package at a time (`plain` or `sparkytestkit`). IntelliJ runs selected tests in a single JVM without sbt's `testGrouping`, so running both packages together triggers Sparky's profile-conflict check because `plain` uses `patchedEngine` while `sparkytestkit` defaults to `planRewrites`. If you want to run both together in IntelliJ, pass `-Dsparky.profile=patchedEngine -Dsparky.components=DELTA_LAKE` in the run configuration's VM options.

## Source

Browse the complete project on GitHub: [examples/iot-hub](https://github.com/BitsOfBigData/Sparky/tree/main/examples/iot-hub).
