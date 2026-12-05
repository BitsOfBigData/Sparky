# iot-analytics

Spark Structured Streaming job: meter readings from Kafka → statistics per meter, kept in Spark's
state store → Kafka. Its tests run Spark's own `format("kafka")` source and sink on Sparky's
in-memory Kafka: no Docker, every test on its own broker, suites in parallel.

## Flow

```
Kafka "readings" ─ from_json ─ groupByKey(meterNumber) ─ flatMapGroupsWithState ─ to_json ─ Kafka "meter-stats"
                                                           (state: MeterStats)      (update mode)
```

- Input (`readings`): `{"meterNumber","readingTimestamp","value","unit"}`; records that are not JSON
  or lack the meter, timestamp or value are dropped.
- State per meter (`MeterStats`): number of readings, `min` / `max` with the reading timestamp
  (`minAt` / `maxAt`; on equal values the earlier reading), first and last reading timestamp.
  Kept in the checkpoint, so a restart continues where it stopped.
- Output (`meter-stats`, key = meter number): the new stats of every meter that had readings in a
  micro-batch (output mode update).

```json
{"meterNumber":"M-1","readings":3,"min":2.5,"minAt":"2026-11-27T10:02:00.000Z","max":7.25,
 "maxAt":"2026-11-27T10:03:00.000Z","firstReadingAt":"2026-11-27T10:01:00.000Z","lastReadingAt":"2026-11-27T10:03:00.000Z"}
```

Run: `KAFKA_BOOTSTRAP_SERVERS=... IOT_ANALYTICS_CHECKPOINT=... sbt run` (topics: `READINGS_TOPIC`,
`STATS_TOPIC`).

## Tests

An example of the [Sparky](../../README.md) repository with its own sbt build. Run sbt in this
directory; Sparky is compiled from the repository's sources (`ProjectRef(file("../.."), "sparkyKafka")`).
Do not run sbt here and in the root at the same time.

```bash
sbt test            # or: just test
```

`src/test/scala` is written as a project without Sparky writes it, against Kafka in Docker
(`KafkaTestCluster`). Adopting Sparky changed three marked lines in `AnalyticsSuite.scala` plus the
`sparky-kafka` test dependency; the job's code did not change:

1. the session: `SparkySession.builder().profile(SparkyProfiles.planRewrites())` instead of
   `SparkSession.builder().master("local[*]")`;
2. the broker address: `SparkyExtensions.InMemoryKafka.newBroker().bootstrapServers` instead of the
   container's, a broker of its own per test;
3. the test producer: `SparkyExtensions.InMemoryKafka.createProducer(props)` instead of
   `new KafkaProducer(props)`, from the same `Properties`.

Spark's `readStream/read/write/writeStream.format("kafka")` reach the in-memory broker by
`kafka.bootstrap.servers` (sparky-kafka puts them on it; offsets, limits and checkpoints stay
Spark's code). The stats topic is read back with `spark.read.format("kafka")`, unchanged on both.
Because each test has its own broker and checkpoint, the suites run at the same time
(`Test / testForkedParallel := true`); `ConcurrencySpec` also runs four queries at once.

Uncomment the "Before Sparky" lines (and comment the Sparky ones) to run on Kafka in Docker. Both
pass the same six tests (2026-11-28: 8-10 s in memory, 18 s with the container).
