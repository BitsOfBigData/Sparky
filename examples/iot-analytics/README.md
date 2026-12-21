# iot-analytics

`iot-analytics` is a stateful Spark Structured Streaming job that reads meter readings from Kafka (`readings`), maintains running per-meter statistics in Spark's state store via `flatMapGroupsWithState` (count, minimum and maximum with their timestamps, first and last reading), and emits updated statistics in `update` mode to Kafka (`meter-stats`).

Spark reads and writes real Kafka topics. Each concurrent query has a separate checkpoint.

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
| `ConcurrencySpec` | 1 | 4 streaming queries launched concurrently (`Future.traverse`), each with its own topic pair, verifying complete isolation |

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

`TestSpark.session` explicitly keeps `.config("spark.sql.shuffle.partitions", "2")` from the original suite. Because user `.config(...)` values win over profile defaults, `planRewrites` logs a warning and leaves the 2-partition stateful shuffle untouched.

### 2. Kafka in Docker

Tests share one native Kafka container per test process. Each test passes unique topic names to the application and uses a fresh checkpoint. Docker must be running. Pull `apache/kafka-native:4.0.0` before timing a run.

## Reproduce

By default the tests start native Kafka with Testcontainers. To use a disposable broker already running in Docker, set `SPARKY_EXAMPLE_KAFKA=localhost:9092`. Use a dedicated test broker because the examples create topics and write test records.


Docker is required. Do not run `sbt` here and in the repository root at the same time.

```bash
cd examples/iot-analytics
just test                  # or: sbt test
just test-only '*StatsSpec'
```

## Source

Browse the complete project on GitHub: [examples/iot-analytics](https://github.com/BitsOfBigData/Sparky/tree/main/examples/iot-analytics).
