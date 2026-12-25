package org.apache.spark.sql.iceberg.sparky

import java.util.concurrent.atomic.AtomicLong

import org.apache.iceberg.{DataFile, FileFormat, Snapshot, Table}
import org.apache.iceberg.spark.SparkSchemaUtil
import org.apache.iceberg.spark.source.{SparkTable, SparkyIcebergBridge}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Literal, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{
  AppendData,
  LocalRelation,
  LogicalPlan,
  OverwriteByExpression,
  ReplaceData
}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.connector.write.RowLevelOperationTable
import org.apache.spark.sql.execution.command.LeafRunnableCommand
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.sparky.SparkSessionCompat

/** Shared configuration, counters, and fallback guard for in-memory Iceberg DML and writes. */
@com.bitsofbigdata.sparky.InternalApi
object InMemoryIcebergDml {
  val Enabled  = com.bitsofbigdata.sparky.SparkyOptions.ICEBERG_IN_MEMORY_DML_ENABLED
  val MaxBytes = com.bitsofbigdata.sparky.SparkyOptions.ICEBERG_IN_MEMORY_DML_MAX_BYTES
  val DefaultMaxBytes: Long = 4L * 1024 * 1024

  val runs: AtomicLong      = new AtomicLong(0)
  val fallbacks: AtomicLong = new AtomicLong(0)
  @volatile var lastFallbackReason: Option[String] = None

  private val fallbackDepth = ThreadLocal.withInitial[Int](() => 0)

  def inFallback: Boolean = fallbackDepth.get() > 0

  def withFallback[T](body: => T): T = {
    fallbackDepth.set(fallbackDepth.get() + 1)
    try body
    finally fallbackDepth.set(fallbackDepth.get() - 1)
  }

  def enabled(session: SparkSession): Boolean =
    session.sessionState.conf.getConfString(Enabled, "false").toBoolean

  def maxBytes(session: SparkSession): Long =
    session.sessionState.conf.getConfString(MaxBytes, DefaultMaxBytes.toString).toLong

  def resetCounters(): Unit = {
    runs.set(0)
    fallbacks.set(0)
    lastFallbackReason = None
  }

  def classic(spark: SparkSession): SparkSessionCompat.ClassicSession = SparkSessionCompat.requireClassic(spark)

  def unsupportedWapOrBranch(spark: SparkSession, rel: DataSourceV2Relation, st: SparkTable): Option[String] = {
    val conf = spark.sessionState.conf
    if (conf.getConfString("spark.wap.id", "").nonEmpty) Some("WAP id set")
    else if (conf.getConfString("spark.wap.branch", "").nonEmpty) Some("WAP branch set")
    else if (st.branch() != null) Some("non-main branch write")
    else if (IcebergSparkCompat.isTimeTravel(rel, st)) Some("time travel target")
    else if (DriverIcebergState.isMetadataTable(st.table())) Some("metadata table")
    else {
      val fmt = st.table().properties().getOrDefault("write.format.default", "parquet")
      if (!fmt.equalsIgnoreCase(FileFormat.PARQUET.name())) Some(s"non-parquet write format $fmt")
      else None
    }
  }
}

/**
 * Post-hoc resolution rule: intercepts copy-on-write `ReplaceData` (`MERGE INTO`, `UPDATE`,
 * `DELETE`), `AppendData` (`INSERT INTO` / `writeTo.append`), and full-table
 * `OverwriteByExpression` on Iceberg `SparkTable`s when `spark.sparky.iceberg.inMemoryDml.enabled`
 * is on. Unsupported cases fall back to Spark + Iceberg's native execution.
 */
@com.bitsofbigdata.sparky.InternalApi
class InMemoryIcebergDmlRule(session: SparkSession) extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!InMemoryIcebergDml.enabled(session) || InMemoryIcebergDml.inFallback || plan.isStreaming) return plan
    plan match {
      case r: ReplaceData if r.resolved && !IcebergSparkCompat.hasSchemaEvolution(r) =>
        (r.table, r.originalTable) match {
          case (rloRel: DataSourceV2Relation, orig: DataSourceV2Relation)
              if rloRel.table.isInstanceOf[RowLevelOperationTable] && orig.table.isInstanceOf[SparkTable] =>
            val rlo = rloRel.table.asInstanceOf[RowLevelOperationTable]
            val st = orig.table.asInstanceOf[SparkTable]
            if (rlo.table.eq(st) && SparkyIcebergBridge.isCopyOnWrite(rlo.operation))
              InMemoryIcebergReplaceDataCommand(r, orig, st, rlo)
            else r
          case _ => r
        }

      case a: AppendData if a.resolved && a.outputResolved && !a.writeOptions.contains("branch") =>
        a.table match {
          case target: DataSourceV2Relation if target.table.isInstanceOf[SparkTable] =>
            val st = target.table.asInstanceOf[SparkTable]
            if (!IcebergSparkCompat.hasSchemaEvolution(a) && InMemoryIcebergDml.unsupportedWapOrBranch(session, target, st).isEmpty)
              InMemoryIcebergWriteCommand(a, target, st, a.query, overwriteAll = false)
            else a
          case _ => a
        }

      case o: OverwriteByExpression
          if o.resolved && o.outputResolved && o.deleteExpr == Literal.TrueLiteral && !o.writeOptions.contains("branch") =>
        o.table match {
          case target: DataSourceV2Relation if target.table.isInstanceOf[SparkTable] =>
            val st = target.table.asInstanceOf[SparkTable]
            if (!IcebergSparkCompat.hasSchemaEvolution(o) && InMemoryIcebergDml.unsupportedWapOrBranch(session, target, st).isEmpty)
              InMemoryIcebergWriteCommand(o, target, st, o.query, overwriteAll = true)
            else o
          case _ => o
        }

      case other => other
    }
  }
}

/**
 * In-memory copy-on-write DML (`MERGE INTO`, `UPDATE`, `DELETE`) for small Iceberg tables:
 * eliminates the `DynamicFileFilter` subquery job (which re-evaluates the source plan) and the
 * Spark write job, runs Spark's own already-resolved `ReplaceData.query` (e.g. `MergeRows`,
 * `Filter`, `Project`) once in memory, writes genuine Parquet `DataFile`s on the driver via
 * [[DriverIcebergWriter]], and commits atomically via `table.newOverwrite()` / `table.newFastAppend()`.
 */
@com.bitsofbigdata.sparky.InternalApi
case class InMemoryIcebergReplaceDataCommand(
    @transient originalPlan: ReplaceData,
    @transient originalTable: DataSourceV2Relation,
    @transient sparkTable: SparkTable,
    @transient rloTable: RowLevelOperationTable)
  extends LeafRunnableCommand with Logging {

  override val output: Seq[Attribute] = Nil

  override def run(spark: SparkSession): Seq[Row] = {
    val table = sparkTable.table()
    val maxBytes = InMemoryIcebergDml.maxBytes(spark)
    val reason = checkEligibility(spark, table, maxBytes)
    InMemoryIcebergDml.lastFallbackReason = reason
    if (reason.isDefined) {
      return fallback(spark, reason.get)
    }

    val snapOpt = DriverIcebergState.resolveSnapshot(sparkTable, isTimeTravel = IcebergSparkCompat.isTimeTravel(originalTable, sparkTable), refresh = true)
    val schema = table.schema()
    val targetDataOpt = DriverIcebergState.readSnapshot(table, snapOpt, schema, maxBytes)
    if (targetDataOpt.isEmpty) {
      return fallback(spark, "snapshot ineligible (delete files, non-parquet, or > maxBytes)")
    }
    val targetData = targetDataOpt.get
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis

    // Detect insert-only MERGE (no target files replaced).
    val isInsertOnly = originalPlan.groupFilterCondition.contains(Literal.FalseLiteral) || !referencesRlo(originalPlan.query)

    // Replace the RowLevelOperationTable scan inside ReplaceData.query with a LocalRelation over targetData.
    var projectionFailed = false
    val rewrittenQuery = replaceRloScans(originalPlan.query, targetData, caseSensitive, () => projectionFailed = true)
    if (projectionFailed) {
      return fallback(spark, "unsupported metadata or column projection in DML query")
    }

    // Check schema did not change since analysis.
    if (SparkSchemaUtil.convert(schema).fields.map(f => (f.name, f.dataType)).toSeq !=
        sparkTable.schema().fields.map(f => (f.name, f.dataType)).toSeq) {
      return fallback(spark, "table schema changed since analysis")
    }

    InMemoryIcebergDml.runs.incrementAndGet()

    // Rewrite any joined Iceberg tables inside the DML query to cached LocalRelations, then
    // evaluate directly in memory (falling back to Spark executeCollect for complex operators).
    val queryWithDriverScans =
      if (DriverIcebergScanRule.enabled(spark)) new DriverIcebergScanRule(spark).rewriteReads(rewrittenQuery)
      else rewrittenQuery
    val rawRows: IndexedSeq[InternalRow] = InMemoryPlanEvaluator.eval(spark, queryWithDriverScans)

    // Project query output to exact Iceberg table columns.
    val projectedRows: IndexedSeq[InternalRow] = IcebergRowProjectionCompat.projectReplaceDataRows(originalPlan, rawRows)

    val existingFiles = targetData.dataFiles
    if (isInsertOnly) {
      if (projectedRows.nonEmpty) {
        val newFiles = DriverIcebergWriter.write(spark, table, schema, projectedRows)
        val append = table.newFastAppend()
        newFiles.foreach { case (df, _) => append.appendFile(df) }
        append.commit()
        val newSnapId = table.currentSnapshot().snapshotId()
        DriverIcebergState.putSnapshot(table, newSnapId, schema, targetData.files ++ newFiles)
        recache(spark)
      }
    } else if (existingFiles.nonEmpty || projectedRows.nonEmpty) {
      val newFiles = DriverIcebergWriter.write(spark, table, schema, projectedRows)
      val overwrite = table.newOverwrite()
      existingFiles.foreach(overwrite.deleteFile)
      newFiles.foreach { case (df, _) => overwrite.addFile(df) }
      overwrite.commit()
      Option(table.currentSnapshot()).foreach { snap =>
        DriverIcebergState.putSnapshot(table, snap.snapshotId(), schema, newFiles)
      }
      recache(spark)
    }
    Seq.empty
  }

  private def checkEligibility(spark: SparkSession, table: Table, maxBytes: Long): Option[String] = {
    InMemoryIcebergDml.unsupportedWapOrBranch(spark, originalTable, sparkTable).orElse {
      // Iceberg v3 row lineage requires tracking _row_id / _last_updated_sequence_number across rewrites.
      val fmtVer = table.properties().getOrDefault("format-version", "2")
      if (fmtVer == "3") Some("Iceberg v3 row lineage")
      else None
    }
  }

  private def referencesRlo(plan: LogicalPlan): Boolean = {
    var found = false
    plan.foreach {
      case rel: DataSourceV2Relation if rel.table.isInstanceOf[RowLevelOperationTable] && rel.table.asInstanceOf[RowLevelOperationTable].table.eq(sparkTable) =>
        found = true
      case _ =>
    }
    found
  }

  private def replaceRloScans(
      plan: LogicalPlan,
      targetData: DriverIcebergState.SnapshotData,
      caseSensitive: Boolean,
      onFail: () => Unit): LogicalPlan = {
    val transformed = plan.transformDown {
      case rel: DataSourceV2Relation if rel.table.isInstanceOf[RowLevelOperationTable] && rel.table.asInstanceOf[RowLevelOperationTable].table.eq(sparkTable) =>
        DriverIcebergState.projectToOutput(targetData, rel.output, caseSensitive, allowRowMeta = true) match {
          case Some(rows) => LocalRelation(rel.output, rows)
          case None =>
            onFail()
            rel
        }
    }
    transformed.transformExpressions {
      case sq: SubqueryExpression => sq.withNewPlan(replaceRloScans(sq.plan, targetData, caseSensitive, onFail))
    }
  }

  private def recache(spark: SparkSession): Unit = {
    val classic = InMemoryIcebergDml.classic(spark)
    classic.sharedState.cacheManager.recacheByPlan(classic, originalTable)
  }

  private def fallback(spark: SparkSession, reason: String): Seq[Row] = {
    logDebug(s"sparky-iceberg: falling back to native ReplaceData for ${sparkTable.name()}: $reason")
    InMemoryIcebergDml.lastFallbackReason = Some(reason)
    InMemoryIcebergDml.fallbacks.incrementAndGet()
    InMemoryIcebergDml.withFallback {
      val classic = InMemoryIcebergDml.classic(spark)
      classic.sessionState.executePlan(originalPlan).executedPlan.executeCollect()
        .map(r => org.apache.spark.sql.catalyst.CatalystTypeConverters.convertToScala(r, originalPlan.schema).asInstanceOf[Row])
        .toSeq
    }
  }
}

/**
 * Direct driver-side `AppendData` (`INSERT INTO` / `writeTo.append`) and full-table
 * `OverwriteByExpression` for small Iceberg tables: skips Spark's write job, writes genuine
 * Parquet `DataFile`s via [[DriverIcebergWriter]], commits via `table.newFastAppend()` or
 * `table.newOverwrite()`, and updates [[DriverIcebergState]].
 */
@com.bitsofbigdata.sparky.InternalApi
case class InMemoryIcebergWriteCommand(
    @transient originalPlan: LogicalPlan,
    @transient targetRelation: DataSourceV2Relation,
    @transient sparkTable: SparkTable,
    @transient query: LogicalPlan,
    overwriteAll: Boolean)
  extends LeafRunnableCommand with Logging {

  override val output: Seq[Attribute] = Nil

  override def run(spark: SparkSession): Seq[Row] = {
    val table = sparkTable.table()
    val fmtVer = table.properties().getOrDefault("format-version", "2")
    if (fmtVer == "3") return fallback(spark, "Iceberg v3")

    val reason = InMemoryIcebergDml.unsupportedWapOrBranch(spark, targetRelation, sparkTable)
    if (reason.isDefined) return fallback(spark, reason.get)

    table.refresh()
    val schema = table.schema()
    val sparkType = SparkSchemaUtil.convert(schema)
    val queryTypes = query.output.map(_.dataType)
    val tableTypes = sparkType.fields.map(_.dataType).toSeq
    if (queryTypes != tableTypes) {
      return fallback(spark, "query output types differ from table schema")
    }

    val prevSnap: Option[Snapshot] = Option(table.currentSnapshot())
    val maxBytes = InMemoryIcebergDml.maxBytes(spark)
    if (overwriteAll) {
      val delFiles = prevSnap.flatMap(s => Option(s.summary()).flatMap(m => Option(m.get("total-delete-files"))))
        .flatMap(s => scala.util.Try(s.toLong).toOption).getOrElse(0L)
      if (delFiles > 0L) return fallback(spark, "table has delete files")
    }

    // If appending, capture cached previous files before committing so we can keep the cache warm.
    val prevCachedFiles: Option[IndexedSeq[(DataFile, IndexedSeq[InternalRow])]] =
      if (overwriteAll) None
      else prevSnap match {
        case None    => Some(IndexedSeq.empty)
        case Some(s) => DriverIcebergState.getCached(table, s.snapshotId(), schema.schemaId()).map(_.files)
      }

    // For full overwrite, gather existing DataFiles to delete.
    val existingFilesToDelete: Option[IndexedSeq[DataFile]] =
      if (!overwriteAll) Some(IndexedSeq.empty)
      else prevSnap match {
        case None => Some(IndexedSeq.empty)
        case Some(s) =>
          DriverIcebergState.getCached(table, s.snapshotId(), schema.schemaId()) match {
            case Some(cached) => Some(cached.dataFiles)
            case None =>
              val tasks = table.newScan().useSnapshot(s.snapshotId()).planFiles()
              try {
                val buf = scala.collection.mutable.ArrayBuffer.empty[DataFile]
                val it = tasks.iterator()
                while (it.hasNext) {
                  val t = it.next()
                  if (!t.deletes().isEmpty) return fallback(spark, "table has delete files")
                  buf += t.file()
                }
                Some(buf.toIndexedSeq)
              } finally tasks.close()
          }
      }

    InMemoryIcebergDml.runs.incrementAndGet()
    val queryWithDriverScans =
      if (DriverIcebergScanRule.enabled(spark)) new DriverIcebergScanRule(spark).rewriteReads(query)
      else query
    val rows: IndexedSeq[InternalRow] = InMemoryPlanEvaluator.eval(spark, queryWithDriverScans)

    val newFiles = DriverIcebergWriter.write(spark, table, schema, rows)
    if (overwriteAll) {
      val del = existingFilesToDelete.get
      if (del.nonEmpty || newFiles.nonEmpty) {
        val ov = table.newOverwrite()
        del.foreach(ov.deleteFile)
        newFiles.foreach { case (df, _) => ov.addFile(df) }
        ov.commit()
        Option(table.currentSnapshot()).foreach { snap =>
          if (newFiles.map(_._1.fileSizeInBytes()).sum <= maxBytes) {
            DriverIcebergState.putSnapshot(table, snap.snapshotId(), schema, newFiles)
          }
        }
      }
    } else if (newFiles.nonEmpty) {
      val append = table.newFastAppend()
      newFiles.foreach { case (df, _) => append.appendFile(df) }
      append.commit()
      Option(table.currentSnapshot()).foreach { snap =>
        prevCachedFiles.foreach { prev =>
          val combined = prev ++ newFiles
          if (combined.map(_._1.fileSizeInBytes()).sum <= maxBytes) {
            DriverIcebergState.putSnapshot(table, snap.snapshotId(), schema, combined)
          }
        }
      }
    }
    val classic = InMemoryIcebergDml.classic(spark)
    classic.sharedState.cacheManager.recacheByPlan(classic, targetRelation)
    Seq.empty
  }

  private def fallback(spark: SparkSession, reason: String): Seq[Row] = {
    logDebug(s"sparky-iceberg: falling back to native write for ${sparkTable.name()}: $reason")
    InMemoryIcebergDml.lastFallbackReason = Some(reason)
    InMemoryIcebergDml.fallbacks.incrementAndGet()
    InMemoryIcebergDml.withFallback {
      val classic = InMemoryIcebergDml.classic(spark)
      classic.sessionState.executePlan(originalPlan).executedPlan.executeCollect()
      Seq.empty
    }
  }
}
