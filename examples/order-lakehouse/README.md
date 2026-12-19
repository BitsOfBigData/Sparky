# order-lakehouse

An e-commerce order lakehouse reads customer updates and order lifecycle events from two Kafka topics in one Spark Structured Streaming query and maintains five Apache Iceberg tables: `customers`, `orders` (hidden-partitioned by `region, months(order_date)`), `order_events`, `daily_revenue`, and `dead_letter`.

Every micro-batch (`OrderBatchProcessor`) exercises window deduplication, Iceberg `MERGE INTO`, `DELETE FROM`, `MERGE ... WHEN NOT MATCHED BY SOURCE THEN DELETE`, hidden partitioning, and snapshot time travel (`VERSION AS OF`). Because all 22 tests use Sparky's in-memory Kafka stub on every profile — including `stock` — this project is a clean engine-only benchmark for Apache Iceberg, both sequentially and in parallel.

## Pipeline

```text
order-lakehouse  ·  Structured Streaming + foreachBatch  ·  Apache Iceberg + Kafka

  Kafka "customers" ─┐
                     ├─> spark.readStream.format("kafka")  (one query,
  Kafka "orders" ────┘     subscribe="customers,orders")    AvailableNow in tests
                                     │
                                     v
               .writeStream.foreachBatch(OrderBatchProcessor.processBatch)
                                     │
       ┌─────────────────────────────┼─────────────────────────────┐
       v topic == "customers"        │                             v topic == "orders"
  from_json(customerEventSchema)     │                    from_json(orderEventSchema)
       │                             │                             │
   ┌───┴────┐                        │           ┌─────────────────┼──────────────┐
   v bad    v valid                  │           v malformed       v PURGE        v non-purge
  [side]  Window(customer_id)        │         [side output]    distinct()      left join customers
  [APPEND] [shuffle]                 │         [APPEND]         [shuffle]       [shuffle]
  dead_     │                        │         dead_letter         │               │
  letter    v                        │                             │        ┌──────┴──────┐
       [MERGE INTO] [shuffle]        │                             │        v invalid     v valid
       customers                     │                             │     [side output]  ┌─┴──────┐
       (newest updated_at)           │                             │     [APPEND]       v        v
                                     │                             │     dead_letter [APPEND] Window(order_id)
                                     │                             │                 order_   [shuffle]
                                     │                             v                 events      │
                                     │                    [DELETE FROM] [shuffle]                v
                                     │                    orders (PURGE)             [MERGE INTO] [shuffle]
                                     │                                               orders (region,
                                     │                                                 months(order_date))
                                     └─────────────────── if ordersChanged ──────────────────────┘
                                                                 │
                                                                 v
                                     filter(status != "CANCELLED")
                                     .groupBy(region, order_date).agg(count, sum) [shuffle]
                                                                 │
                                                                 v
                                     [MERGE INTO] daily_revenue                   [shuffle]
                                     ... WHEN NOT MATCHED BY SOURCE THEN DELETE

legend: [shuffle] stage boundary · [MERGE INTO]/[DELETE FROM]/[APPEND] Iceberg writes
        [side output] dead_letter routing without failing the batch
```

## What the tests cover

22 integration tests across 4 ScalaTest suites under `src/test/scala/com/bitsofbigdata/sparky/orderlakehouse/`, running concurrently by default (`ORDER_LAKEHOUSE_PARALLEL=false` for sequential). Each test gets its own `spark.newSession()`, in-memory Kafka broker, checkpoint, and unique Iceberg table prefix.

| Suite | Tests | What it checks |
|---|---:|---|
| `CustomerSpec` | 4 | Multi-region inserts, newer update via Iceberg `MERGE INTO`, stale `updated_at` ignored, in-batch deduplication followed by order enrichment |
| `OrderLifecycleSpec` | 7 | `CREATED → PENDING → PAID → SHIPPED` transitions and `order_events` audit log, stale events ignored, `PURGE` via Iceberg `DELETE FROM`, hidden partitioning by `(region, months(order_date))`, same-batch customer + order enrichment, multiple events in one batch, empty rerun no-op |
| `RevenueSpec` | 5 | `daily_revenue` per `(region, order_date)`, cancelled orders excluded, removing empty days with `WHEN NOT MATCHED BY SOURCE THEN DELETE`, `PURGE` revenue update, incremental batches across days |
| `ValidationAndSnapshotsSpec` | 6 | Unknown customer, negative amount, malformed JSON on either topic, and unknown `event_type` routed to `dead_letter`; Iceberg snapshot history and `VERSION AS OF` time travel; `IcebergTesting.icebergOperations` and `lastSnapshotSummary` |

## Adopting Sparky

### 1. The session (required)

Swap `SparkSession.builder()` for `SparkySession.builder()` using `SparkyProfiles.envConfigured(...)` so the suite defaults to `patchedEngine` while letting `SPARKY_PROFILE` switch to `stock`, `singleNodeConfig`, or `planRewrites`.

*File: `examples/order-lakehouse/src/test/scala/com/bitsofbigdata/sparky/orderlakehouse/OrderLakehouseSuite.scala`*

Before:

```scala
SparkSession.builder()
  .master("local[*]")
  .appName("order-lakehouse-tests")
  .config("spark.sql.session.timeZone", "UTC")
  .getOrCreate()
```

After:

```scala
val defaultProfile = SparkyProfiles.patchedEngine(SparkyComponents.ICEBERG)
val baseProfile = SparkyProfiles.envConfigured(default = defaultProfile)
val profile =
  if (icebergTuning) baseProfile
  else baseProfile.without(
    "iceberg-planning", "iceberg-catalog", "iceberg-write",
    "iceberg-sparky-extensions", "iceberg-driver-state",
    "iceberg-in-memory-dml", "iceberg-lean-writes",
  )

SparkySession.builder()
  .profile(profile)
  .appName("order-lakehouse-tests")
  .config("spark.sql.session.timeZone", "UTC")
  .getOrCreate()
```

Setting `SPARKY_ICEBERG_TUNING=false` drops Iceberg-specific setting groups (leaving only `iceberg-wiring`) so you can compare `sparky-core` alone against `sparky-core` + `sparky-iceberg`.

### 2. The Kafka address (optional, removes Docker)

Each test opens its own in-memory Kafka broker instead of sharing a Docker container, and seeds topics directly with `broker.send(...)` (so no raw `KafkaProducer` or `KafkaConsumer` wrappers are needed).

*File: `examples/order-lakehouse/src/test/scala/com/bitsofbigdata/sparky/orderlakehouse/OrderLakehouseSuite.scala`*

Before:

```scala
val bootstrapServers = kafkaContainer.getBootstrapServers
```

After:

```scala
val broker = SparkyExtensions.InMemoryKafka.newBroker()
val bootstrapServers = broker.bootstrapServers
```

## Benchmark

2026-12-12, 16-core Linux, JDK 21, Spark 4.2.0, Iceberg `1.13.0-SNAPSHOT` (Apache Snapshots). Single run per setup, ScalaTest "Run completed in" across all 22 tests, compilation excluded. Every row uses Sparky's in-memory Kafka stub (no Docker), so differences reflect engine and Iceberg optimizations only.

| Setup | Sequential | Parallel | Tests |
|---|---:|---:|---:|
| `stock` (plain Spark + Iceberg) | 40.5 s | 20.5 s | 22 passed |
| `singleNodeConfig` (core only) | 26.2 s | 15.6 s | 22 passed |
| `singleNodeConfig` + `sparky-iceberg` | 25.2 s | 16.0 s | 22 passed |
| `planRewrites` (core only) | 23.4 s | 14.5 s | 22 passed |
| `planRewrites` + `sparky-iceberg` | 23.7 s | 14.1 s | 22 passed |
| `patchedEngine` (core only) | 19.6 s | 11.5 s | 22 passed |
| `patchedEngine` + `sparky-iceberg` | 15.3 s | 9.5 s | 22 passed |

## Reproduce

No Docker required. Do not run `sbt` here and in the repository root at the same time.

```bash
cd examples/order-lakehouse
just test                        # patchedEngine + ICEBERG, parallel
just test-profile stock          # plain Spark + Iceberg
just test-seq patchedEngine      # sequential (ORDER_LAKEHOUSE_PARALLEL=false)
just run-test-allprofiles        # stock vs core-only vs + sparky-iceberg across all profiles
```

To run against Sparky published to `~/.m2` (`sbt publishM2` in the repo root), prefix with `SPARKY=published`.

## Source

Browse the complete project on GitHub: [examples/order-lakehouse](https://github.com/BitsOfBigData/Sparky/tree/main/examples/order-lakehouse).
