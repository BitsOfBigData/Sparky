package com.bitsofbigdata.sparky.iceberg

import com.bitsofbigdata.sparky.ConfGroup
import org.apache.spark.sql.iceberg.sparky.{DriverIcebergScanRule, InMemoryIcebergDml}

/**
 * Apache Iceberg groups of the `ICEBERG` component. [[semanticsPreserving]] (every profile)
 * removes fixed per-scan / per-commit overhead without changing Iceberg's semantics: ACID
 * snapshots, schema evolution, partitioning and time travel all stay. [[patchedEngineOnly]]
 * replaces Iceberg's scan and DML execution paths on small tables (profile `patchedEngine`).
 * Keys verified against Iceberg 1.13 (Spark 4.2 runtime).
 */
@com.bitsofbigdata.sparky.Experimental
object IcebergConfGroups {

  private val Cat = "spark.sql.catalog.spark_catalog."

  val IcebergExtension      = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
  val IcebergSessionCatalog = "org.apache.iceberg.spark.SparkSessionCatalog"
  val IcebergCatalog        = "org.apache.iceberg.spark.SparkCatalog"

  /** Iceberg's own session wiring (extension + Hadoop-backed SparkSessionCatalog). */
  val wiring: ConfGroup = ConfGroup(
    "iceberg-wiring",
    Map(
      "spark.sql.extensions"            -> IcebergExtension,
      "spark.sql.catalog.spark_catalog" -> IcebergSessionCatalog,
      Cat + "type"                      -> "hadoop"
    ),
    static = true
  )

  /** Sparky's Iceberg rules ([[SparkyIcebergExtensions]]), inert until their groups below switch them on. */
  val sparkyExtensions: ConfGroup = ConfGroup(
    "iceberg-sparky-extensions",
    Map("spark.sql.extensions" -> classOf[SparkyIcebergExtensions].getName),
    static = true
  )

  /**
   * Scan & planning overhead: force local manifest planning, skip HDFS/FS block locality lookups,
   * adaptive split-size recomputation, and CBO column stats reporting on tiny test tables.
   */
  val planning: ConfGroup = ConfGroup(
    "iceberg-planning",
    Map(
      "spark.sql.iceberg.data-planning-mode"                  -> "local",
      "spark.sql.iceberg.delete-planning-mode"                -> "local",
      "spark.sql.iceberg.locality.enabled"                    -> "false",
      "spark.sql.iceberg.read.adaptive-split-size.enabled"    -> "false",
      "spark.sql.iceberg.report-column-stats"                 -> "false"
    )
  )

  /**
   * Catalog-level caching and metrics overhead: keep Iceberg's table cache and content-addressed
   * Avro manifest cache enabled in memory, and silence `LoggingMetricsReporter` formatting per
   * scan/commit.
   */
  val catalog: ConfGroup = ConfGroup(
    "iceberg-catalog",
    Map(
      Cat + "cache-enabled"             -> "true",
      Cat + "io.manifest.cache-enabled" -> "true",
      Cat + "metrics-reporter-impl"     -> classOf[NoOpMetricsReporter].getName
    ),
    static = true
  )

  /**
   * Write-path extras: disable extra distribution shuffles/sorts on writes and DML, enable fanout
   * for partitioned writes without a sort, and write uncompressed metadata/manifest files (fully
   * spec-compliant Iceberg tables).
   */
  val write: ConfGroup = ConfGroup(
    "iceberg-write",
    Map(
      "spark.sql.iceberg.distribution-mode"                       -> "none",
      Cat + "table-default.write.distribution-mode"               -> "none",
      Cat + "table-default.write.delete.distribution-mode"        -> "none",
      Cat + "table-default.write.update.distribution-mode"        -> "none",
      Cat + "table-default.write.merge.distribution-mode"         -> "none",
      Cat + "table-default.write.spark.fanout.enabled"            -> "true",
      Cat + "table-default.write.metadata.compression-codec"      -> "none",
      Cat + "table-default.write.manifest.compression-codec"      -> "uncompressed",
      "spark.sql.iceberg.compression-codec"                       -> "uncompressed",
      Cat + "table-default.write.parquet.compression-codec"       -> "uncompressed",
      Cat + "table-default.write.avro.compression-codec"          -> "uncompressed"
    )
  )

  /**
   * patchedEngine: read small immutable Iceberg snapshots directly on the driver and cache them
   * by `(tableUuid, snapshotId, schemaId)`, bypassing Spark scan jobs and repeated Parquet reads.
   */
  val driverState: ConfGroup = ConfGroup(
    "iceberg-driver-state",
    Map(DriverIcebergScanRule.Enabled -> "true")
  )

  /**
   * patchedEngine: run copy-on-write MERGE, UPDATE, DELETE and small INSERT/OVERWRITE directly on
   * the driver (eliminating DynamicFileFilter subqueries and write Spark jobs) while still writing
   * genuine Iceberg Parquet data files and committing real snapshots via Iceberg's Table API.
   */
  val inMemoryDml: ConfGroup = ConfGroup(
    "iceberg-in-memory-dml",
    Map(InMemoryIcebergDml.Enabled -> "true")
  )

  /**
   * patchedEngine: cheaper writes for tiny test files:
   *  - no Parquet dictionary encoding;
   *  - per-file metrics limited to row counts (`counts` instead of `truncate(16)` min/max bounds).
   */
  val leanWrites: ConfGroup = ConfGroup(
    "iceberg-lean-writes",
    Map(
      Cat + "table-default.write.metadata.metrics.default" -> "counts",
      "spark.sql.parquet.compression.codec"                -> "uncompressed",
      "parquet.enable.dictionary"                          -> "false"
    )
  )

  /** Every profile: semantics-preserving settings. */
  val semanticsPreserving: Seq[ConfGroup] = Seq(planning, catalog, write)

  /** Profile `patchedEngine` adds these: Iceberg internals replaced. */
  val patchedEngineOnly: Seq[ConfGroup] = Seq(sparkyExtensions, driverState, inMemoryDml, leanWrites)

  /** The component's groups for a profile level. */
  def forLevel(patchedEngine: Boolean): Seq[ConfGroup] =
    wiring +: (semanticsPreserving ++ (if (patchedEngine) patchedEngineOnly else Nil))

  lazy val known: Seq[ConfGroup] = wiring +: (semanticsPreserving ++ patchedEngineOnly)

  def byName(name: String): ConfGroup =
    known.find(_.name == name).getOrElse(
      throw new IllegalArgumentException(s"unknown iceberg group '$name' (known: ${known.map(_.name).mkString(", ")})"))
}
