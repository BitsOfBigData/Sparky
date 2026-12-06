# iot-hub

Spark Structured Streaming job: meters and readings from Kafka, versioned readings in Delta Lake
and back to Kafka.

## Flow

```
Kafka "devices" ──map(parseMeter)──┐                     (JSON -> IotMessage, Kryo encoder)
                                   ├─ union ─ foreachBatch(BatchProcessor)
Kafka "readings" ─map(parseReading)┘
```

Per micro-batch (`BatchProcessor`):

1. meters → MERGE into `meters` by `meterNumber` (newest `updatedAt` wins, older updates ignored);
2. readings normalized (`ReadingValidation.normalize`: value rounded to 3 decimals) in a typed
   `flatMap`; a reading for which it throws goes to the **error topic** (below) and is dropped, then
   readings are joined with meter details read back from `meters`;
3. validation (`ReadingValidation`: known meter, value required, value not less than 0, not in the
   future); rejected readings and malformed messages → `rejected`;
4. `last_reading` joined; a reading not newer than its meter's last reading is *late*;
5. only if the batch has late readings: the batch's meters' readings in
   `[oldest reading of the batch, now()]` are loaded from `readings`; the current version of a
   reading is the newest `ingressTimestamp` (Kafka record timestamp);
6. dedup: within the batch the newest ingress wins; readings equal to their current version are dropped;
7. new and changed readings → output topic with `currentVersion` / `previousVersion`,
   appended to `readings` (version = previous + 1), `last_reading` updated with MERGE.

Delta writes are idempotent per batch (txnAppId/txnVersion); Kafka is written first, so a replayed
batch re-sends at most what is not in Delta yet (at least once).

Output message (key = `meterNumber`):

```json
{"meterNumber":"M-1","readingTimestamp":"2026-11-27T10:10:00.000Z",
 "meter":{"deviceId":"dev-1","location":"Gdansk","meterType":"electricity"},
 "currentVersion":{"value":1.25,"unit":"kWh","ingressTimestamp":"...","version":2},
 "previousVersion":{"value":1.0,"unit":"kWh","ingressTimestamp":"...","version":1}}
```

`previousVersion` is `null` for a new reading.

### Error topic

`ErrorReporter` wraps a typed function (`mapPartitions`): when it throws for a record, the record
goes to `errorsTopic` (key `topic/partition/offset`,
`{"topic","partition","offset","ingressTimestamp","input","error","message"}`) and the rest of the
batch goes on, so one bad record cannot fail the query on every restart. A Kafka producer is not
serializable, so the job gets an `ErrorProducerFactory` (a serializable `() => Producer[String, String]`,
`IotHubConfig.errorProducer`) and creates the producer on the executor, on a task's first error,
closed when the task ends. The error topic may live on another cluster
(`errorsBootstrapServers`, default `bootstrapServers`). Default producer: a `KafkaProducer` on that
cluster; tests pass one from `SparkyExtensions.InMemoryKafka`.

Known case (`ErrorTopicSpec`): `"value": 1e400` is valid JSON but larger than a double; Jackson
reads it as `Infinity`, and rounding it with `BigDecimal` throws `NumberFormatException`.

## Build and test

An example of the [Sparky](../../README.md) repository with its own sbt build (the main build does not
know about it). Run sbt in this directory; Sparky is compiled from the repository's sources
(`ProjectRef(file("../.."), ...)`), so changes in Sparky are tested right away.
`SPARKY=published sbt test` uses the artifacts in `~/.m2` instead (`sbt publishM2` in the repository
root), as a project outside the repository would. Do not run sbt here and in the root at the same
time: both builds compile Sparky into the same `target/` directories.

Tests need no Docker by default: every hub runs on its own in-memory Kafka broker (`sparky-kafka`),
reached by the job's unchanged `format("kafka")` through `kafka.bootstrap.servers`.
`IOT_HUB_SUITE=original` runs the plain set as written without Sparky, on Kafka in testcontainers
(`apache/kafka-native`, `KafkaTestCluster`).

### Tests run concurrently

Both sets run their tests at the same time, by changes to the suites and the build only (no spec
changed):

- `Test / testForkedParallel` (and `parallelExecution`): suites in parallel in the forked JVM;
  `IOT_HUB_PARALLEL=false` runs one test at a time (for comparison or debugging). The test JVM
  gets `-Xmx6g` when parallel.
- `ParallelTestExecution` in `IotHubSuite` (both sets): the tests of a suite in parallel, each in a
  suite instance of its own.
- Per test: a Spark session of its own (`newSession()` on the JVM's one SparkContext: own SQL conf,
  own streaming queries; the job sets Delta's `txnAppId` in the session conf), a unique `appId`
  (query name, `txnAppId`), its own in-memory broker, topics, tables and checkpoint.
- Testkit set: `Isolation` restores the conf and stops the streams of the test's session, but no
  longer clears the cache or drops catalog objects (shared by all sessions).

2026-11-28, 16 cores (sequential → concurrent):

| | sequential | concurrent |
|---|---|---|
| plain, `SparkyIotHubSuite` (patchedEngine) | 29 s | 14 s |
| plain, `OriginalIotHubSuite` (stock, Docker) | 5 min 7 s | 3 min 30 s |
| testkit, stock | ~5 min | 3 min 40 s |
| testkit, singleNodeConfig | 1 min 22 s | 43 s |
| testkit, planRewrites | 77 s | 40 s |
| testkit, patchedEngine | 36 s | 14.5 s |

2026-12-06, Apple M4 Mac mini (10 cores, 16 GB), plain set (sequential → concurrent):
`SparkyIotHubSuite` 17 s → 10 s, `OriginalIotHubSuite` 4 min 2 s → 3 min 14 s (Kafka image already
pulled). Before 2026-12-06 `IOT_HUB_PARALLEL=false` still ran the tests of a suite in parallel
(`ParallelTestExecution`); the suite traits now drop ScalaTest's distributor when it is set. The
2026-11-28 sequential numbers above were measured before the tests ran concurrently at all.

`singleNodeConfig` and `planRewrites` run Spark with `local[1]`: concurrent tests share one task
slot. `patchedEngine` runs most jobs inline on the test's own thread, so it scales best.

### Two sets of tests

```
src/test/scala/com/bitsofbigdata/sparky/iothub/
  plain/           tests as a project without Sparky writes them
  sparkytestkit/   the same tests on sparky-testkit's helpers, + DeltaCommitsSpec
src/test/resources/              log4j2 config, used by both
```

One test folder, one sbt `Test` configuration with every Sparky module (sparky-delta-lake,
sparky-kafka, sparky-testkit) as a test dependency; the two sets are told apart by package. They
share no code: each package has its own `IotHubSuite` and copies of the specs (the testkit set's
`KafkaTestCluster` is commented out, kept for reference). The plain set does not use the testkit,
although it is on the classpath.

`sbt test` runs each set in a forked JVM of its own, one after the other (`testGrouping` by
package): a JVM has one SparkContext, and the sets choose profiles differently (plain:
patchedEngine in `TestSpark`; testkit: `SPARKY_PROFILE`, default planRewrites). `sbt testPlain` /
`sbt testTestkit` (command aliases for `testOnly <package>.*`) run one set.

**In IntelliJ** run a set with "Run" on its package (`plain` or `sparkytestkit`), or a single spec.
IntelliJ runs what you pick in one JVM with its own runner (not sbt's `testGrouping`), so running
both packages at once fails: the testkit's `SparkyTestSession` refuses a JVM whose session was
built with another profile; add `-Dsparky.profile=patchedEngine -Dsparky.components=DELTA_LAKE`
to the run configuration's VM options if you want that. After pulling build changes, reload the
sbt project in IntelliJ ("Reload All sbt Projects"): an import from before sparky-kafka existed
leaves it off the test classpath (`SparkyExtensions.InMemoryKafka needs the module sparky-kafka`).

- **`plain`** shows adopting Sparky in an existing project, with three suites:

  | suite | what it is |
  |---|---|
  | `OriginalIotHubSuite` | the tests' setup as written without Sparky: plain `SparkSession`, Kafka in Docker (`KafkaTestCluster`), real `KafkaProducer` / `KafkaConsumer` / `AdminClient`, the job's default error producer |
  | `SparkyIotHubSuite` | the same with Sparky: the original's lines kept as "Before Sparky" comments next to the Sparky ones |
  | `IotHubSuite` | what the specs extend: forwards to one of the two, chosen by `IOT_HUB_SUITE` (`original` or `sparky`, default `sparky`) |

  The two implementations share no code; `IotHubTestApi` / `TestHub` only list what the specs use,
  so `IotHubSuite` can forward. One choice per test JVM (the two build different sessions).

  ```bash
  sbt testPlain                          # SparkyIotHubSuite (just test-plain)
  IOT_HUB_SUITE=original sbt testPlain   # OriginalIotHubSuite (just test-original), needs Docker
  ```

  In `SparkyIotHubSuite` the session is built in `TestSpark`; the change was the marked lines
  (`SparkySession.builder().profile(SparkyProfiles.patchedEngine(SparkyComponents.DELTA_LAKE))`
  instead of `SparkSession.builder().master("local[*]")`) plus the `sparky-delta-lake` test
  dependency. Kafka was switched the same way (`sparky-kafka` test dependency), with marked lines:
  - `newHub`: the broker address, `SparkyExtensions.InMemoryKafka.newBroker().bootstrapServers`
    instead of the container's. The job's `readStream/write.format("kafka")` and `published`
    (`spark.read.format("kafka")`) run on it unchanged; the container's fetch-wait options are
    commented out (nothing to wait for in memory);
  - `TestKafka` (`KafkaTestCluster.scala`): the test producer and the topic admin, from
    `SparkyExtensions.InMemoryKafka` instead of `KafkaProducer` / `AdminClient`, same settings;
  - `ErrorTopic`: the job's error producer factory and the error-topic reader, likewise.

  2026-11-28: the 30 specs take 29 s on `SparkyIotHubSuite` (patchedEngine, in-memory Kafka), 40 s
  with only the Kafka lines switched back to Docker, 5 min 7 s on `OriginalIotHubSuite` (plain
  Spark, Docker).
- **`sparkytestkit`** uses sparky-testkit's helpers, each picked on its own:
  `SparkyTestSession` (profile from `SPARKY_PROFILE`, `stock` included), `TestPaths`,
  `DataFrameAssertions`, `DeltaTesting`, and `Isolation` in ScalaTest's `beforeEach`/`afterEach`.
  Each hub gets an in-memory broker for all its topics (`SparkyExtensions.InMemoryKafka.newBroker()`);
  test records are sent with the broker's producer and the error topic is read back with `records`
  (no consumer, no polling). `SPARKY_PROFILE=stock` changes the Spark profile only; Kafka stays in
  memory.
  `DeltaCommitsSpec` adds checks the plain tests have no helpers for (Delta history, Spark job counts).

```bash
sbt test                                 # both sets, a JVM each
sbt testPlain                            # package plain
sbt testTestkit                          # package sparkytestkit
SPARKY_PROFILE=patchedEngine sbt testTestkit
```

Or with [just](https://github.com/casey/just) (`just --list`):

```bash
just test                           # both
just test-plain
just test-testkit                   # profile planRewrites
just test-profile stock             # testkit tests on plain Spark + Delta, no Sparky
just test-only '*LateReadingSpec'   # in both
just run-test-allprofiles           # testkit tests on stock, singleNodeConfig, planRewrites, patchedEngine + summary table
just run-test-allprofiles "planRewrites patchedEngine"
```

`run-test-allprofiles` keeps logs in `target/test-profiles/<profile>.log` and exits non-zero if any
profile failed.

Run: `KAFKA_BOOTSTRAP_SERVERS=... IOT_HUB_BASE_PATH=... IOT_HUB_CHECKPOINT=... sbt run`
(topics: `DEVICES_TOPIC`, `READINGS_TOPIC`, `OUTPUT_TOPIC`).
