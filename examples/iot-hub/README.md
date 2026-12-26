# iot-hub

Smart meters emit device metadata and periodic meter readings onto two Kafka topics. `iot-hub` ingests both streams in one Spark Structured Streaming query, maintains a current meter registry and a versioned history of readings in four Delta Lake tables, routes malformed records and runtime parsing failures without stopping the batch, and publishes every new or corrected reading to a downstream Kafka topic.

Because each micro-batch combines Kryo-encoded typed Datasets, window deduplication, conditional historical lookbacks for late readings, executor-side Kafka error producers, and idempotent Delta `MERGE INTO` and `APPEND` writes (`txnAppId` / `txnVersion`), it exercises almost every fixed overhead that makes real Spark streaming suites slow. The project includes two test packages: `plain` (120 tests, comparing plain Spark + Docker Kafka against Sparky with your own helpers) and `sparkytestkit` (122 tests on `sparky-testkit`).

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

Two test packages live under `src/test/scala/com/bitsofbigdata/sparky/iothub/`: `plain` (120 tests, project's own test harness) and `sparkytestkit` (the same 120 tests on `sparky-testkit` plus `DeltaCommitsSpec`, 122 tests total). Each package runs in its own forked JVM.

| Suite | Package | Tests | What it checks |
|---|---|---:|---|
| `DeliverySpec` | `plain` / `sparkytestkit` | 5 | Output JSON (`currentVersion` / `previousVersion`), same-`batchId` idempotent replay, checkpoint restart, empty run no-op, 25 meters × 2 readings |
| `ErrorTopicSpec` | `plain` / `sparkytestkit` | 2 | `1e400` (`Infinity` → `BigDecimal` `NumberFormatException`) routed to `iot-hub-errors` while batch continues; clean batches send no errors |
| `IngestionSpec` | `plain` / `sparkytestkit` | 5 | Both Kafka topics unioned, Kryo `IotMessage` encoding, malformed JSON and missing fields to `rejected`, Kafka timestamp as `ingressTimestamp` |
| `LateReadingSpec` | `plain` / `sparkytestkit` | 7 | Skipping history when no late readings, late correction becomes version 2 with `previousVersion`, duplicate drop, newest `ingressTimestamp` across 4 versions, in-batch dedup, `last_reading` update, scoped history window |
| `MeterSpec` | `plain` / `sparkytestkit` | 4 | Insert new meters, update via `MERGE INTO`, in-batch dedup by `updatedAt`, stale `updatedAt` ignored |
| `ReadingSpec` | `plain` / `sparkytestkit` | 7 | Enrichment from `meters`, unknown meter / negative / missing / future timestamp rejection, multi-rule reasons joined with `"; "`, `last_reading` monotonic advance |
| `PipelineSpec` | `plain` / `sparkytestkit` | 90 | Shared streaming cases covering payloads, validation, version history and recovery |
| `DeltaCommitsSpec` | `sparkytestkit` only | 2 | `deltaOperations` and unchanged `deltaVersion` on empty run; `assertSingleStage` on `last_reading` query |

**Total:** 120 tests (`plain`) + 122 tests (`sparkytestkit`) = 242 test executions.

Each `PipelineSpec` case starts with fresh topics, tables and a checkpoint. Both packages run the same cases through their own implementation of `HubFixture`.

- `PayloadCases` (49) checks 18 malformed inputs alongside valid neighbors, 12 numeric boundaries, 11 combinations of broken rules and 8 partial device records.
- `HistoryCases` (41) checks 18 corrections or replays at different points in a history, 8 meter tie-breaks, 8 duplicate-reading scenarios and 7 multi-meter recovery sequences. A restart reuses the checkpoint within the case.

## Adopting Sparky

The plain fixture already runs tests in parallel. Change `SparkSession.builder()` to `SparkySession.builder()` in the shared session factory. The original Delta configuration, Kafka container, clients, assertions and parallel runner stay in place. The default profile is `planRewrites`. Set `SPARKY_PROFILE=patchedEngine` to opt into engine patches.

The testkit fixture shares one `SparkyTestContext`. Each test gets a session, schema, directory and Kafka namespace. Pass the strings returned by `scope.kafka.createTopics(...)` into the job. The scope cleans up after the test. Both fixtures run Spark's Kafka connector against `apache/kafka-native:4.0.0`.

## Benchmark

2026-12-26, Linux, Ryzen 7 5700G (8 cores, 16 threads), JDK 21, Spark 4.2.0, Delta 4.4.1, a development version of Sparky 0.3.0.
Each run is a ScalaTest run in its own JVM, with the native Docker image already pulled. Concurrent Sparky runs and sequential `patchedEngine` are medians of three runs, the others one run.
Timing includes session and container startup and excludes sbt compilation.

### Sequential vs concurrent

The one-line switch changes the session builder. ScalaTest already runs IoT Hub tests concurrently by default. Each test gets its own Spark session, Kafka topics and checkpoint paths.

Stock Spark ran the same 120 tests in **19 min 28 s sequentially** and **14 min 20 s concurrently**. Compare each Sparky timing with stock in the same execution mode.

| Execution | `singleNodeConfig` | `planRewrites` | `patchedEngine` |
| --- | ---: | ---: | ---: |
| Sequential | 4 min 51 s | 4 min 26 s | 1 min 22 s |
| Concurrent | 1 min 5 s | 1 min 3 s | 25.25 s |
| Speedup from concurrency | **4.48×** | **4.22×** | **3.25×** |

Every run passed the same 120 tests with a 6 GiB JVM heap limit and Spark on `local[*]`. Only the execution mode changed within each column. Run concurrently, `patchedEngine` is **34.1× faster than stock Spark** and **2.6× faster than `singleNodeConfig`**, which is mostly plain Spark settings; run one at a time, 14.2× and 3.5×. `planRewrites` is close to `singleNodeConfig` in this suite.

### Beyond manual tuning, on 4 threads

Measured on 2026-12-26 with a development version of Sparky 0.3.0 on a small machine: Intel i5-5250U (2015, 2 cores, 4 threads), 15 GB RAM, Linux, JDK 21, Spark 4.2.0, 4 GiB heap. Every run is a fresh JVM with its own native Kafka container; all 120 tests passed in all runs. ScalaTest ran the tests on 4 threads, Spark on `local[*]`.

| Profile | Median | Runs | vs stock | vs `singleNodeConfig` |
| --- | ---: | --- | ---: | ---: |
| `stock` | 1 h 52 min 47 s | one run | 1.0× | |
| `singleNodeConfig` | 7 min 11 s | 7:02, 7:11, 7:15 | 15.7× | 1.00× |
| `planRewrites` (default) | 6 min 24 s | 6:17, 6:24, 6:36 | 17.6× | 1.12× |
| `patchedEngine` | **2 min 13 s** | 2:09, 2:13, 2:16 | **50.9×** | **3.24×** |

`singleNodeConfig` is mostly plain Spark settings, which you can set without Sparky, so the last column is what Sparky adds beyond tuning. All runs had the same 4 GiB heap, which may be tight for stock Spark. Do not compare these times with the ones from the 16-thread machine.

### Concurrent fixtures vs stock Spark

Measured on 2026-12-21, before the speedups of 0.3.0, all against the same concurrent stock run. They compare the two fixtures; the current numbers are above. Speedups use stock Spark as the baseline. `singleNodeConfig` was not measured in these runs; see [the comparison on 4 threads](#beyond-manual-tuning-on-4-threads).

| Fixture | Profile | 120 cases | vs Spark |
| --- | --- | ---: | ---: |
| Original | `stock` | 899.00 s | 1.00× |
| One-line switch | `planRewrites` | 69.00 s | 13.03× |
| One-line switch | `patchedEngine` | 28.69 s | 31.34× |
| Concurrent testkit | `planRewrites` | 70.00 s | 12.84× |
| Concurrent testkit | `patchedEngine` | 32.63 s | 27.55× |

The original and one-line fixtures keep the project's Kafka clients and 10 ms fetch wait. The testkit manages a tuned native container and cleans up each test's resources. All three use `local[*]`.

Across three concurrent `patchedEngine` runs per fixture, including the runs in this table, the median was **29.30 s** for the one-line switch and **32.63 s** for the testkit. The comparison measures the whole fixture, so it cannot isolate the cost of cleanup. Choose the testkit if you want it to manage isolation and cleanup for you.

A separate `patchedEngine` run passed all 122 testkit cases in 33.25 s, including the two additional Delta checks. The table excludes those extra checks.

Use `sbt testMatched` to run the same 120 cases on the concurrent testkit fixture as `sbt testPlain`. The two additional Delta checks run in `sbt testTestkit`.

## Reproduce

By default the tests start native Kafka with Testcontainers. To use a disposable broker already running in Docker, set `SPARKY_EXAMPLE_KAFKA=localhost:9092`. Use a dedicated test broker because the examples create topics and write test records.


Do not run `sbt` here and in the repository root at the same time (they share Sparky's `target/` directories). All three fixtures require Docker.

```bash
cd examples/iot-hub
just test                     # both packages, each in its own forked JVM
just test-plain               # plain set on Sparky with Docker
just test-original            # plain set on plain Spark + Docker Kafka (needs Docker)
SPARKY_PROFILE=planRewrites sbt testPlain
SPARKY_PROFILE=planRewrites sbt testMatched
SPARKY_PROFILE=patchedEngine sbt testPlain
SPARKY_PROFILE=patchedEngine sbt testMatched
just test-profile patchedEngine
just run-test-allprofiles     # testkit set across stock, singleNodeConfig, planRewrites, patchedEngine
```

Reproduce the sequential and concurrent pairs from `examples/iot-hub`.

```bash
for profile in planRewrites patchedEngine; do
  for parallel in false true; do
    IOT_HUB_SUITE=sparky SPARKY_PROFILE="$profile" IOT_HUB_PARALLEL="$parallel" \
      sbt 'set Test / javaOptions += "-Xmx6g"' testPlain
  done
done

IOT_HUB_SUITE=original IOT_HUB_PARALLEL=true sbt testPlain  # concurrent stock baseline
IOT_HUB_SUITE=original IOT_HUB_PARALLEL=false sbt 'set Test / javaOptions += "-Xmx6g"' testPlain
```

To run against Sparky published to `~/.m2` (`sbt publishM2` in the repo root), prefix with `SPARKY=published`.

## Run it in your IDE

In IntelliJ IDEA, open `examples/iot-hub` as its own sbt project and run one package at a time (`plain` or `sparkytestkit`). Use a fresh JVM when switching profiles.

## Source

Browse the complete project on GitHub: [examples/iot-hub](https://github.com/BitsOfBigData/Sparky/tree/main/examples/iot-hub).
