# Sparky

Testing tools for Apache Spark and Delta Lake: fast tests you can trust, at the depth you choose. Successor of micro-spark and
nano-spark (one code base, one API).

| | |
|---|---|
| Spark | 4.2.0 (default), 4.1.4, 4.0.5 (Scala 2.13.18); 3.5.10 (Scala 2.13.18 &amp; 2.12.20) |
| Delta Lake | 4.4.1 (Spark 4.0–4.2), 3.3.3 (Spark 3.5) |
| Apache Iceberg | 1.12.0 (Spark 3.5–4.1, Maven Central), 1.13.0-SNAPSHOT (Spark 4.2, Apache Snapshots) |
| Build | sbt 1.13, JDK 21 for forked tests/runs (`-Dspark.line=3.5\|4.0\|4.1\|4.2`) |

## Sparky 0.2.0

For Spark 4.2 with Scala 2.13, add the following test dependency. Replace `4.2`
with your Spark minor version for 3.5, 4.0 or 4.1.

```scala
libraryDependencies += "com.bitsofbigdata" %% "sparky-all-spark_4.2" % "0.2.0" % Test
```

- **Kafka migration.** The in-memory broker has been removed. Start native Kafka
  with `SparkyExtensions.dockerKafka().start()` or use `.connect(bootstrapServers)`
  with a dedicated test broker.
- **Test isolation.** The experimental `SparkyTestContext` shares a Spark context
  while giving each test its own session, paths, schema and scoped Kafka helpers.
- **API status.** JVM annotations distinguish stable entry points such as
  `SparkySession` and `SparkyProfiles` from experimental APIs and internal code.

## Usage

```scala
import com.bitsofbigdata.sparky.{SparkyComponents, SparkyProfiles, SparkySession}

val spark = SparkySession.builder()
  .profile(SparkyProfiles.planRewrites(SparkyComponents.DELTA_LAKE))
  .config("spark.sql.session.timeZone", "UTC")
  .getOrCreate()
```

Java: the same calls (`SparkyProfiles.planRewrites(SparkyComponents.DELTA_LAKE)`).

**In existing tests** the smallest change is renaming the builder: `SparkSession.builder()` becomes
`SparkySession.builder()`, the rest of the chain (master, settings) stays, and the default profile
`planRewrites()` auto-detects available components (`DELTA_LAKE`, `ICEBERG`, `KAFKA`) from the
classpath. Add `sparky-all` (one dependency pulling every module, with all Spark/Delta/Iceberg/Kafka
dependencies `Provided`), or individual modules (`sparky-core`, `sparky-delta-lake`, `sparky-kafka`,
`sparky-testkit`) as test dependencies. Specs, base classes and helpers stay as they are
([`examples/iot-hub`, package `plain`](examples/iot-hub/src/test/scala/com/bitsofbigdata/sparky/iothub/plain)). `sparky-testkit` is optional: independent helpers (DataFrame
and job assertions, isolation of a shared session, fresh paths, Delta helpers, a shared session
switchable with `-Dsparky.profile`) to pick from, no base class ([docs](https://sparky.bitsofbigdata.com/docs/testkit/)).

## API stability

Use `SparkySession.builder()` and `SparkyProfiles` as the stable JVM entry points. `@Experimental` APIs such as `SparkyTestContext` may change between releases. `@InternalApi` identifies implementation details that applications should avoid.

## Profiles

Each level contains the previous one.

| profile | what it changes | guarantee |
|---|---|---|
| `stock` | Plain Spark (`local[*]`), minimal active component wiring | plain Spark semantics |
| `singleNodeConfig` | Spark settings only, for tiny data on one node (CI): no UI, `local[1]`, 1 shuffle partition, no AQE, interpreted expressions, fork-free local FS | stock Spark semantics |
| `planRewrites` | + plan rules (`SingleStageRule`, `fast-rule-exec`): 1-partition shuffles become a narrow coalesce (one stage, one task) without Catalyst metering | same results as stock (conformance corpus, checked before every release) |
| `patchedEngine` | + replaced Spark internals: shuffle-free jobs inline without the DAGScheduler; with Delta/Iceberg: driver-side table state, in-memory MERGE/UPDATE/DELETE, lean writes | one writing process, reliable storage, test-sized data |
| *(roadmap)* native engine | own engine with a Java-Streams-like API, not a SparkSession | |

Components add their own tuning per level: `DELTA_LAKE` (module `sparky-delta-lake`), `ICEBERG`
(module `sparky-iceberg`), and `KAFKA` (module `sparky-kafka`, fast real-broker defaults + pooled
clients on `patchedEngine`). Zero-arg profiles (`SparkyProfiles.planRewrites()`, `patchedEngine()`,
`SparkySession.builder()`) default to `SparkyComponents.AUTO_DETECT` (pass `SparkyComponents.NONE`
for plain Spark). Two parts of `singleNodeConfig` are code, not settings: `TypedArrayFix` (Spark 4.2
bug with interpreted deserializers) and the fork-free local file system; drop them with
`profile.without("codegen", "local-fs")`.

Sparky only touches sessions built with `SparkySession.builder()`; plain `SparkSession.builder()` sessions are never modified. If code under test calls `SparkSession.builder().getOrCreate()` itself, create the Sparky session first in test setup and Spark returns that session. If you name a profile in code, that is the one you get; if you omit `.profile(...)` or wrap your default in `SparkyProfiles.envConfigured(...)`, `-Dsparky.profile` / `SPARKY_PROFILE` decides (defaulting to `planRewrites`).

## Modules

| module | published | |
|---|---|---|
| `sparky-core` | yes | API, profiles, plan rules, inline engine, fast rule executor |
| `sparky-libs/delta-lake` | yes | component `DELTA_LAKE` |
| `sparky-libs/iceberg` | yes | component `ICEBERG` (driver-side snapshot cache, in-memory DML &amp; writes on `patchedEngine`) |
| `sparky-libs/kafka` | yes | component `KAFKA` (fast real-broker defaults, pooled `AdminClient`/`KafkaConsumer` on `patchedEngine`), `SparkyExtensions.dockerKafka()` (pre-tuned Docker Kafka + `KafkaTap` + batch/tx helpers) ([docs](https://sparky.bitsofbigdata.com/docs/kafka/)) |
| `sparky-testkit` | yes | optional helpers, any test framework: `SparkyTestkit` (`withSparkyTest`), `DataFrameAssertions`, `JobAssertions`, `Isolation`, `TestPaths` / `SparkyPaths`, `DeltaTesting`, `IcebergTesting`, `StreamingTesting`, `SparkyTestSession`; Java: `testkit.junit` (`@SparkyTest`, `SparkyAssertions`, `SparkyDelta`, `SparkyIceberg`, `SparkyStreaming`, `SparkyIsolation`); `SPARKY_STORAGE=local\|s3` |
| `sparky-all` | yes | convenience empty-JAR aggregator pulling `core`, `delta-lake`, `iceberg`, `kafka`, and `testkit` in one dependency |
| `examples/*` | no | own sbt builds, not part of the main build |

## Build and test

```bash
sbt test                                         # default Spark 4.2, all modules, local storage
sbt -Dspark.line=4.1 test                        # Spark 4.1 (also 4.0, 3.5)
sbt -Dspark.line=3.5 "+test"                     # Spark 3.5 on both Scala 2.13 and 2.12
sbt publishM2                                    # into ~/.m2 for other local projects (-Dspark.line=<line> for other lines)
```

## Examples

`examples/` holds realistic projects that try Sparky out, each with its own sbt build that uses
Sparky from this repository's sources (the main build does not know about them):

- [`examples/iot-hub`](examples/iot-hub/README.md): Kafka → Delta Lake streaming job, 120 plain and 122 testkit
  integration tests on native Docker Kafka, in two sets, by package: `plain` (the project's own
  setup, only the session builder switched to Sparky) and `sparkytestkit` (on sparky-testkit's helpers) (`cd examples/iot-hub && just test`, `just run-test-allprofiles`).
- [`examples/iot-analytics`](examples/iot-analytics/README.md): Kafka → per-meter stats (Spark
  state) → Kafka; its tests run Spark's own `format("kafka")` on native Docker Kafka, with distinct topics per test, suites in parallel (`cd examples/iot-analytics && just test`).
- [`examples/order-lakehouse`](examples/order-lakehouse/README.md): Kafka → 5 Apache Iceberg tables
  (hidden partitioning, `MERGE INTO`, `DELETE`, time travel), 22 streaming integration tests on
  `sparky-iceberg` + `sparky-kafka` + `sparky-testkit`, parallel by default, Docker required
  (`cd examples/order-lakehouse && just test`, `just run-test-allprofiles`).

## Docs

User docs: https://sparky.bitsofbigdata.com/docs/

## License

[Functional Source License 1.1, Apache 2.0 future license](LICENSE.md) (`FSL-1.1-ALv2`): use it,
change it, and use it commercially, except in a product that competes with Sparky; each release
becomes Apache 2.0 two years after it is published. Reservation of rights for AI training:
[NOTICE](NOTICE). Pull requests are not accepted: [CONTRIBUTING.md](CONTRIBUTING.md).

