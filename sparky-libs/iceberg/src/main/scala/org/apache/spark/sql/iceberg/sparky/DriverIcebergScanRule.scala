package org.apache.spark.sql.iceberg.sparky

import scala.util.control.NonFatal

import org.apache.iceberg.spark.source.SparkTable
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.plans.logical.{
  AppendData,
  Command,
  CreateTableAsSelect,
  LocalRelation,
  LogicalPlan,
  OverwriteByExpression,
  OverwritePartitionsDynamic,
  ReplaceData,
  ReplaceTableAsSelect,
  WriteDelta
}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation

/**
 * Post-hoc resolution rule: replaces plain batch reads of small Iceberg tables (`SparkTable`) with
 * a `LocalRelation` backed by [[DriverIcebergState]] (direct driver-side Parquet read + immutable
 * snapshot cache).
 *
 * Skips streaming plans, metadata tables (`t.snapshots`, `t.files`, ...), queries requesting
 * metadata columns (`_file`, `_pos`, ...), tables with delete files or non-Parquet files, tables
 * larger than `spark.sparky.iceberg.driverState.maxBytes`, and any DDL/DML target relation.
 */
@com.bitsofbigdata.sparky.InternalApi
class DriverIcebergScanRule(session: SparkSession) extends Rule[LogicalPlan] with Logging {

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!DriverIcebergScanRule.enabled(session) || InMemoryIcebergDml.inFallback || plan.isStreaming) plan
    else transformReads(plan)
  }

  private[sparky] def rewriteReads(plan: LogicalPlan): LogicalPlan = transformReads(plan)

  private def transformReads(plan: LogicalPlan): LogicalPlan = {
    if (plan.isStreaming) return plan
    plan match {
      // Leave row-level writes untouched (handled by InMemoryIcebergDmlRule or stock Iceberg).
      case _: ReplaceData | _: WriteDelta => plan
      // For V2 writes and CTAS/RTAS, only rewrite reads inside `query`, never the target table.
      case a: AppendData =>
        a.copy(query = transformReads(a.query))
      case o: OverwriteByExpression =>
        o.copy(query = transformReads(o.query))
      case o: OverwritePartitionsDynamic =>
        o.copy(query = transformReads(o.query))
      case c: CreateTableAsSelect =>
        c.copy(query = transformReads(c.query))
      case r: ReplaceTableAsSelect =>
        r.copy(query = transformReads(r.query))
      // Other commands (DROP, ALTER, DESCRIBE, TRUNCATE, CALL, DELETE/UPDATE/MERGE fallback, etc.): untouched.
      case _: Command => plan
      // Leaf Iceberg batch read.
      case rel: DataSourceV2Relation if rel.table.isInstanceOf[SparkTable] =>
        rewriteRelation(rel, rel.table.asInstanceOf[SparkTable]).getOrElse(rel)
      // Normal query node: recurse into children and any subquery expressions.
      case other =>
        val withNewChildren = other.mapChildren(transformReads)
        withNewChildren.transformExpressions {
          case sq: SubqueryExpression => sq.withNewPlan(transformReads(sq.plan))
        }
    }
  }

  private val FallbackReadOptions = Set(
    "snapshot-id", "as-of-timestamp", "start-snapshot-id", "end-snapshot-id",
    "start-timestamp", "end-timestamp", "branch", "tag",
    "versionAsOf", "timestampAsOf"
  )

  private def rewriteRelation(rel: DataSourceV2Relation, st: SparkTable): Option[LocalRelation] = {
    try {
      val table = st.table()
      if (DriverIcebergState.isMetadataTable(table)) return None
      if (FallbackReadOptions.exists(rel.options.containsKey)) return None
      val maxBytes = DriverIcebergScanRule.maxBytes(session)
      val snapOpt = DriverIcebergState.resolveSnapshot(st, isTimeTravel = IcebergSparkCompat.isTimeTravel(rel, st), refresh = true)
      val schema = IcebergSparkCompat.resolveSchema(st, table, snapOpt)
      val caseSensitive = session.sessionState.conf.caseSensitiveAnalysis
      for {
        data <- DriverIcebergState.readSnapshot(table, snapOpt, schema, maxBytes)
        rows <- DriverIcebergState.projectToOutput(data, rel.output, caseSensitive, allowRowMeta = false)
      } yield LocalRelation(rel.output, rows)
    } catch {
      case NonFatal(e) =>
        logDebug(s"sparky-iceberg: falling back to SparkTable scan for ${st.name()}: ${e.getMessage}")
        None
    }
  }
}

@com.bitsofbigdata.sparky.InternalApi
object DriverIcebergScanRule {
  val Enabled  = com.bitsofbigdata.sparky.SparkyOptions.ICEBERG_DRIVER_STATE_ENABLED
  val MaxBytes = com.bitsofbigdata.sparky.SparkyOptions.ICEBERG_DRIVER_STATE_MAX_BYTES
  val DefaultMaxBytes: Long = 4L * 1024 * 1024

  def enabled(session: SparkSession): Boolean =
    session.sessionState.conf.getConfString(Enabled, "false").toBoolean

  def maxBytes(session: SparkSession): Long =
    session.sessionState.conf.getConfString(MaxBytes, DefaultMaxBytes.toString).toLong
}
