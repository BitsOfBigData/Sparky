# iot-analytics

`iot-analytics` is a stateful Spark Structured Streaming job that reads meter readings from Kafka (`readings`), maintains running per-meter statistics in Spark's state store via `flatMapGroupsWithState` (count, minimum and maximum with their timestamps, first and last reading), and emits updated statistics in `update` mode to Kafka (`meter-stats`).

It demonstrates Spark's own `format("kafka")` source and sink running on Sparky's in-memory Kafka stub with Spark's stateful streaming engine and checkpoint recovery intact. Because every test gets its own isolated Kafka stub and checkpoint, all three suites run in parallel with no Docker container.

## Pipeline

```text
iot-analytics  ·  Stateful Structured Streaming (update mode)  ·  Kafka

  Kafka "readings"
        │
        v
  spark.readStream.format("kafka")
        .option("subscribe", readingsTopic)
        .option("startingOffsets", "earliest")
        │
        v
  .select(from_json(col("value").cast("string"), ReadingSchema).as("r"))
  .select("r.*")
  .where(meterNumber, readingTimestamp, value are not null) -- drops bad rows
  .as[Reading]
        │
        v
  .groupByKey(_.meterNumber)                                [shuffle]
        │                                                   (partitions=2 in tests)
        v
  .flatMapGroupsWithState(OutputMode.Update, NoTimeout)(MeterStats.update)
        │                                                   state per meter:
        │                                                     readings count,
        │                                                     min/minAt, max/maxAt,
        │                                                     first/lastReadingAt
        v
  .select(col("meterNumber").as("key"), to_json(struct("*")).as("value"))
        │
        v
  .writeStream.format("kafka")                              Kafka "meter-stats"
        .outputMode(OutputMode.Update())
        .option("checkpointLocation", checkpointPath)       -- restart resumes state
        .trigger(Trigger.AvailableNow() in tests)

legend: [shuffle] stage boundary · -- note
```

## What the tests cover

6 integration tests across 3 ScalaTest suites under `src/test/scala/com/bitsofbigdata/sparky/iotanalytics/`. Suites run concurrently inside the forked test JVM (`Test / parallelExecution := true`, `Test / testForkedParallel := true`).

| Suite | Tests | What it checks |
|---|---:|---|
| `StatsSpec` | 3 | `min`, `max`, `count`, `firstReadingAt`/`lastReadingAt` per meter; checkpoint state survives query restart and emits only changed meters in update mode; equal-value ties pick the earlier timestamp regardless of arrival order |
| `InputSpec` | 2 | Malformed JSON and records missing `meterNumber`, `readingTimestamp`, or `value` are dropped; a 7-reading backlog with `maxOffsetsPerTrigger=3` runs 3 micro-batches `[3, 3, 1]` with identical final stats |
| `ConcurrencySpec` | 1 | 4 streaming queries launched concurrently (`Future.traverse`), each on its own in-memory Kafka stub, verifying complete isolation |

## Adopting Sparky

The production job (`src/main/scala`) did not change. Moving the suite onto Sparky takes two edits in `AnalyticsSuite.scala` (plus adding `sparky-all` as a test dependency):

### 1. The session (required)

Swap `SparkSession.builder()` for `SparkySession.builder()`.

*File: `examples/iot-analytics/src/test/scala/com/bitsofbigdata/sparky/iotanalytics/AnalyticsSuite.scala`*

Before:

```scala
SparkSession.builder()
  .master("local[*]")
  .appName("iot-analytics-tests")
  .config("spark.sql.shuffle.partitions", "2")
  .getOrCreate()
```

After:

```scala
SparkySession.builder()
  .profile(SparkyProfiles.planRewrites())
  .appName("iot-analytics-tests")
  .config("spark.sql.shuffle.partitions", "2")
  .getOrCreate()
```

`TestSpark.session` explicitly keeps `.config("spark.sql.shuffle.partitions", "2")` from the original suite. Because user `.config(...)` values win over profile defaults, `planRewrites` logs a warning and leaves the 2-partition stateful shuffle untouched; the time saved comes from `singleNodeConfig`'s settings and from replacing Docker Kafka with the in-memory stub.

### 2. The Kafka address (optional, removes Docker)

Replace the shared Testcontainers broker with a per-test in-memory broker and seed messages via `broker.send(...)` (no raw `KafkaProducer` or `KafkaConsumer` clients are created in tests).

*File: `examples/iot-analytics/src/test/scala/com/bitsofbigdata/sparky/iotanalytics/AnalyticsSuite.scala`*

Before:

```scala
bootstrapServers = KafkaTestCluster.bootstrapServers
```

After:

```scala
val broker = SparkyExtensions.InMemoryKafka.newBroker()
bootstrapServers = broker.bootstrapServers
```

(`KafkaTestCluster.scala` stays in the test folder if you want to compare against Docker.)

## Benchmark

2026-11-28, 16-core Linux, JDK 21, 6 tests, suites in parallel, single run (compilation excluded). This compares plain Spark + Docker Kafka (`apache/kafka-native:4.1.1`) against `planRewrites` + in-memory Kafka stub — an infrastructure + settings comparison:

| Setup | Kafka | Parallel (suites) | Tests |
|---|---|---:|---:|
| Plain Spark (`local[*]`) | Docker (`apache/kafka-native:4.1.1`) | 18 s | 6 passed |
| Sparky (`planRewrites`, `shuffle.partitions=2`) | in-memory stub | 8–10 s | 6 passed |

## Reproduce

No Docker required. Do not run `sbt` here and in the repository root at the same time.

```bash
cd examples/iot-analytics
just test                  # or: sbt test
just test-only '*StatsSpec'
```

## Source

Browse the complete project on GitHub: [examples/iot-analytics](https://github.com/BitsOfBigData/Sparky/tree/main/examples/iot-analytics).
