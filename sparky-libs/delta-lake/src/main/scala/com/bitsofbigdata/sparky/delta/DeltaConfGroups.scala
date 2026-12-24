package com.bitsofbigdata.sparky.delta

import com.bitsofbigdata.sparky.ConfGroup

/**
 * Delta Lake 4.4 groups of the `DELTA_LAKE` component. [[semanticsPreserving]] (every profile)
 * removes fixed per-commit / per-snapshot overhead without changing Delta's semantics: ACID
 * commits, conflict detection, checksums and file statistics all stay. [[patchedEngineOnly]]
 * replaces Delta internals (profile `patchedEngine`). Keys verified against Delta 4.4.1.
 */
@com.bitsofbigdata.sparky.Experimental
object DeltaConfGroups {

  private val P = "spark.databricks.delta."

  val DeltaExtension = "io.delta.sql.DeltaSparkSessionExtension"
  val DeltaCatalog   = "org.apache.spark.sql.delta.catalog.DeltaCatalog"

  /** Delta's own session wiring (extension + catalog). */
  val wiring: ConfGroup = ConfGroup(
    "delta-wiring",
    Map("spark.sql.extensions" -> DeltaExtension, "spark.sql.catalog.spark_catalog" -> DeltaCatalog),
    static = true
  )

  /** Sparky's Delta rules ([[SparkyDeltaExtensions]]), inert until their groups below switch them on. */
  val sparkyExtensions: ConfGroup = ConfGroup(
    "delta-sparky-extensions",
    Map("spark.sql.extensions" -> classOf[SparkyDeltaExtensions].getName),
    static = true
  )

  /**
   * Verification-only work. `forceOnNonUTC` re-reads the whole table state with a Spark job after
   * EVERY commit when the session or JVM time zone is not UTC; `forceVerifyInTests` validates the
   * checksum twice per transaction when the `DELTA_TESTING` env var is set.
   */
  val verification: ConfGroup = ConfGroup(
    "delta-verification",
    Map(
      P + "allFilesInCrc.verificationMode.forceOnNonUTC.enabled" -> "false",
      P + "incremental.commit.forceVerifyInTests"                -> "false"
    )
  )

  /** Snapshot state reconstruction: default is a 50-way shuffle even for a one-file table. */
  val state: ConfGroup = ConfGroup(
    "delta-state",
    Map(
      P + "snapshotPartitions"         -> "1",
      P + "snapshotCache.storageLevel" -> "MEMORY_ONLY"
    )
  )

  /** Tables one test is assumed to use at a time; see [[tableCacheSize]]. */
  val TablesPerTest = 10

  /** Never fewer tables than this: suites that run one test at a time also return to tables of earlier tests. */
  val MinCachedTables = 100

  /** Delta tables kept open: [[TablesPerTest]] for each test that can run in parallel (one per processor), at least [[MinCachedTables]]. */
  def tableCacheSize(processors: Int): Int = math.max(MinCachedTables, TablesPerTest * processors)

  /**
   * Delta keeps up to 10,000 opened tables in a JVM-wide cache, and each entry holds on to its
   * session, plans and RDDs (about 1.6 MiB in examples/iot-hub), so suites that create tables per
   * test grow with every test. Delta drops the least recently used table beyond this size; opening
   * it again reads its log again. Delta reads the setting once per JVM, with the first table.
   */
  val tableCache: ConfGroup = ConfGroup(
    "delta-table-cache",
    Map(P + "delta.log.cacheSize" -> tableCacheSize(Runtime.getRuntime.availableProcessors()).toString)
  )

  /**
   * Write-path extras. Optimized writes add their own shuffle outside the planner; checkpoints
   * every 10 commits add a job plus log cleanup (stored as a table-property default, so tables
   * stay protocol-compliant).
   */
  val write: ConfGroup = ConfGroup(
    "delta-write",
    Map(
      P + "optimizeWrite.enabled"                       -> "false",
      P + "autoCompact.enabled"                         -> "false",
      P + "properties.defaults.checkpointInterval"      -> "100"
    )
  )

  /**
   * patchedEngine: Delta table state computed on the driver ([[org.apache.spark.sql.delta.sparky.DriverTableState]])
   * for plain reads, instead of Spark queries over the log (needs [[SparkyDeltaExtensions]]).
   */
  val driverState: ConfGroup = ConfGroup(
    "delta-driver-state",
    Map(org.apache.spark.sql.delta.sparky.DriverStateReadRule.Enabled -> "true")
  )

  /** Answers "was this `txnAppId`/`txnVersion` already written?" for appends without Spark queries. */
  val driverTxn: ConfGroup = ConfGroup(
    "delta-driver-txn",
    Map(org.apache.spark.sql.delta.sparky.DriverTxnWrite.Enabled -> "true")
  )

  /**
   * patchedEngine: MERGE, UPDATE and DELETE of small tables in memory (`InMemoryMergeCommand`,
   * `InMemoryUpdateCommand`, `InMemoryDeleteCommand`): same results, metrics and commit as Delta's
   * commands, without their per-phase Spark jobs.
   */
  val inMemoryDml: ConfGroup = ConfGroup(
    "delta-in-memory-dml",
    Map(org.apache.spark.sql.delta.sparky.InMemoryMergeCommand.Enabled -> "true")
  )

  /**
   * patchedEngine: cheaper writes for tiny files, measured on 10-row tables (patchedEngine):
   *  - no file list in the `.crc` checksum: Delta 4.4 only writes it (never reads it back for table
   *    state) and computes it by collecting the previous version's files with a typed query on
   *    every commit whose previous checksum lacks it, e.g. every table creation (93 -> 45 ms);
   *  - per-file statistics limited to `numRecords` (default table property
   *    `delta.dataSkippingNumIndexedCols=0`): min/max/null counts only serve data skipping, which
   *    driver-state reads do not use; row counts stay for DML metrics and record validation (append
   *    44 -> 33 ms);
   *  - parquet files uncompressed and without dictionary encoding (parquet-mr 1.36 -> 0.54 ms per
   *    10-row file); files are larger, contents the same.
   */
  val leanWrites: ConfGroup = ConfGroup(
    "delta-lean-writes",
    Map(
      P + "allFilesInCrc.enabled"                          -> "false",
      P + "properties.defaults.dataSkippingNumIndexedCols" -> "0",
      "spark.sql.parquet.compression.codec"                -> "uncompressed",
      "parquet.enable.dictionary"                          -> "false"
    )
  )

  /** Every profile: semantics-preserving settings. */
  val semanticsPreserving: Seq[ConfGroup] = Seq(verification, state, tableCache, write)

  /** Profile `patchedEngine` adds these: Delta internals replaced. */
  val patchedEngineOnly: Seq[ConfGroup] = Seq(sparkyExtensions, driverState, driverTxn, inMemoryDml, leanWrites)

  /** The component's groups for a profile level. */
  def forLevel(patchedEngine: Boolean): Seq[ConfGroup] =
    wiring +: (semanticsPreserving ++ (if (patchedEngine) patchedEngineOnly else Nil))

  lazy val known: Seq[ConfGroup] = wiring +: (semanticsPreserving ++ patchedEngineOnly :+ deterministicMergeSource)

  /**
   * Opt-in, NOT applied by default: skip MERGE source materialization. Delta materializes any
   * non-Delta source (one extra job + local checkpoint) to protect against non-deterministic
   * sources; skipping it is only safe when the source is deterministic.
   */
  val deterministicMergeSource: ConfGroup = ConfGroup(
    "delta-deterministic-merge-source",
    Map(P + "merge.materializeSource" -> "none")
  )

  def byName(name: String): ConfGroup =
    known.find(_.name == name).getOrElse(
      throw new IllegalArgumentException(s"unknown delta group '$name' (known: ${known.map(_.name).mkString(", ")})"))

  /**
   * Fails fast when an environment flag would silently add verification work to every
   * transaction (`DELTA_TESTING`) or turn on Spark's test-only plan validation (`SPARK_TESTING`).
   */
  def assertNoTestingFlags(): Unit = {
    val set = Seq("DELTA_TESTING", "SPARK_TESTING").filter(sys.env.contains) ++
      Seq("spark.testing").filter(sys.props.contains)
    if (set.nonEmpty)
      throw new IllegalStateException(
        s"sparky: ${set.mkString(", ")} is set; it makes Spark/Delta run extra validation on every query/commit")
  }
}
