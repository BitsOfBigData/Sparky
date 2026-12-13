# order-lakehouse

Spark Structured Streaming + Apache Iceberg example: customer and order lifecycle events from Kafka
→ five Iceberg tables (with hidden partitioning, `MERGE INTO`, `DELETE`, `INSERT`, and time travel).

## Flow

```
Kafka "customers" ──┐
                    ├─ foreachBatch(OrderBatchProcessor)
Kafka "orders" ─────┘
  1. customers   -> Iceberg MERGE INTO (newest updated_at wins)
  2. orders      -> validate + join customers -> bad rows to dead_letter
  3. orders      -> Iceberg DELETE (PURGE) + MERGE INTO (partitioned by region, months(order_date))
  4. order_events-> Iceberg append audit trail
  5. daily_revenue -> recompute active revenue -> Iceberg MERGE INTO (... WHEN NOT MATCHED BY SOURCE DELETE)
```

## Build and test

An example of the [Sparky](../../README.md) repository with its own sbt build (the main build does
not know about it). Run sbt in this directory; Sparky is compiled from the repository's sources
(`ProjectRef(file("../.."), ...)`). `SPARKY=published sbt test` uses `~/.m2` instead. Do not run sbt
here and in the root at the same time.

Tests run on Sparky's in-memory Kafka (`sparky-kafka`) and Apache Iceberg (`sparky-iceberg`) with
zero Docker containers, 22 integration tests across 4 suites, concurrently by default
(`ORDER_LAKEHOUSE_PARALLEL=false` runs sequentially).

```bash
just test                                 # default profile (patchedEngine + ICEBERG)
just test-profile stock                   # plain Spark + Iceberg, no Sparky
just test-profile planRewrites            # planRewrites + ICEBERG
just run-test-allprofiles                 # stock vs core-only vs + sparky-iceberg across all profiles
```
