package org.apache.spark.sql.delta.sparky

import java.util.concurrent.TimeUnit

import scala.collection.mutable

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, BindReferences, EqualTo, Expression, GenericInternalRow, InterpretedMutableProjection, InterpretedUnsafeProjection, JoinedRow, Literal, Predicate, PredicateHelper, UnsafeRow}
import org.apache.spark.sql.catalyst.plans.logical.{DeltaMergeIntoClause, DeltaMergeIntoMatchedClause, DeltaMergeIntoMatchedDeleteClause, DeltaMergeIntoMatchedUpdateClause, DeltaMergeIntoNotMatchedBySourceClause, DeltaMergeIntoNotMatchedBySourceDeleteClause, DeltaMergeIntoNotMatchedBySourceUpdateClause, DeltaMergeIntoNotMatchedClause, LocalRelation, LogicalPlan}
import org.apache.spark.sql.delta.{DeltaErrors, DeltaOperations, NumRecordsStats, OptimisticTransaction, RowTracking}
import org.apache.spark.sql.sparky.SparkSessionCompat
import org.apache.spark.sql.delta.actions.{AddFile, FileAction}
import org.apache.spark.sql.delta.commands.{MergeIntoCommand, MergeIntoCommandBase}
import org.apache.spark.sql.delta.commands.merge.MergeIntoMaterializeSourceReason
import org.apache.spark.sql.delta.files.TahoeFileIndex
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.{BinaryType, BooleanType, ByteType, DateType, IntegerType, LongType, ShortType, StringType, StructType, TimestampNTZType, TimestampType}

/**
 * nano's MERGE for small tables: same clauses, same results, same commit as Delta's
 * `MergeIntoCommand`, without its Spark jobs and query planning per phase.
 *
 *  1. The table state (files, txn versions) comes from [[DriverTableState]] (driver-side log replay).
 *  2. Target rows are read once, with the file each row comes from; source rows are read once
 *     (so no source materialization is needed: the source is evaluated exactly once).
 *  3. The merge runs in memory: a hash join on the equi-join keys of the condition, the rest of
 *     the condition and the clause conditions/actions evaluated with interpreted Catalyst
 *     expressions (the resolved expressions of Delta's command, so semantics are Delta's).
 *     Delta's rules are kept: first applicable clause wins, a target row matched by more than
 *     one source row is an error (except for a single unconditional DELETE), and only files with
 *     touched rows are rewritten, their other rows copied.
 *  4. The rewritten and inserted rows are written by the transaction (`txn.writeFiles`: Delta's
 *     writer, invariants, generated columns, stats) and committed with Delta's MERGE operation,
 *     SQL metrics and idempotency (txnAppId/txnVersion), via Delta's own `MergeIntoCommandBase`.
 *
 * Falls back to Delta's command for anything else: schema evolution, CDF, deletion vectors,
 * column mapping, row tracking, identity columns, a log segment with a checkpoint, a table above
 * `spark.sparky.delta.inMemoryDml.maxBytes`.
 */
@com.bitsofbigdata.sparky.InternalApi
case class InMemoryMergeCommand(
    @transient source: LogicalPlan,
    @transient target: LogicalPlan,
    @transient catalogTable: Option[CatalogTable],
    @transient targetFileIndex: TahoeFileIndex,
    condition: Expression,
    matchedClauses: Seq[DeltaMergeIntoMatchedClause],
    notMatchedClauses: Seq[DeltaMergeIntoNotMatchedClause],
    notMatchedBySourceClauses: Seq[DeltaMergeIntoNotMatchedBySourceClause],
    migratedSchema: Option[StructType],
    trackHighWaterMarks: Set[String],
    schemaEvolutionEnabled: Boolean)
  extends MergeIntoCommandBase with PredicateHelper with InMemoryMergeCompat {

  override val output: Seq[Attribute] = Seq(
    AttributeReference("num_affected_rows", LongType)(),
    AttributeReference("num_updated_rows", LongType)(),
    AttributeReference("num_deleted_rows", LongType)(),
    AttributeReference("num_inserted_rows", LongType)())

  private def delta: MergeIntoCommand = MergeIntoCommand(source, target, catalogTable, targetFileIndex, condition,
    matchedClauses, notMatchedClauses, notMatchedBySourceClauses, migratedSchema, trackHighWaterMarks,
    schemaEvolutionEnabled)

  override def run(spark: SparkSession): Seq[Row] = {
    metrics("executionTimeMs").set(0)
    metrics("scanTimeMs").set(0)
    metrics("rewriteTimeMs").set(0)
    runMerge(spark)
  }

  override protected def runMerge(spark: SparkSession): Seq[Row] = {
    var fallbackReason: Option[String] = None
    val ran = recordDeltaOperation(targetDeltaLog, "delta.dml.merge") {
      val startTime = System.nanoTime()
      val committed = targetDeltaLog.withNewTransaction(catalogTable) { txn =>
        val unsupported = InMemoryMergeCommand.unsupportedReason(spark, this, txn.snapshot)
        InMemoryRewrite.lastFallbackReason = unsupported
        if (unsupported.isDefined) {
          fallbackReason = unsupported
          false
        } else {
          val state = DriverTableState.of(txn.snapshot).getOrElse(
            throw new IllegalStateException(s"sparky MERGE: no driver-side state for version ${txn.snapshot.version}"))
          if (InMemoryTxn.alreadyExecuted(spark, state)) false
          else {
            val targetCols = target.schema.fields.map(f => (f.name, f.dataType)).toSeq
            val latestCols = txn.metadata.schema.fields.map(f => (f.name, f.dataType)).toSeq
            if (targetCols != latestCols) {
              throw DeltaErrors.schemaChangedSinceAnalysis(atAnalysis = target.schema, latestSchema = txn.metadata.schema)
            }
            txn.readWholeTable()
            performedSecondSourceScan = false
            InMemoryMergeCommand.runs.incrementAndGet()
            commit(spark, txn, mergeInMemory(spark, txn, state), startTime)
            true
          }
        }
      }
      if (committed) classic(spark).sharedState.cacheManager.recacheByPlan(classic(spark), target)
      committed
    }
    if (fallbackReason.isDefined) {
      InMemoryMergeCommand.fallbacks.incrementAndGet()
      return delta.run(spark)
    }
    sendDriverMetrics(spark, metrics)
    if (!ran) Seq.empty
    else {
      val updated = metrics("numTargetRowsUpdated").value
      val deleted = metrics("numTargetRowsDeleted").value
      val inserted = metrics("numTargetRowsInserted").value
      Seq(Row(updated + deleted + inserted, updated, deleted, inserted))
    }
  }

  private def classic(spark: SparkSession): SparkSessionCompat.ClassicSession = SparkSessionCompat.requireClassic(spark)

  private def mergeInMemory(spark: SparkSession, txn: OptimisticTransaction, state: DriverTableState): Seq[FileAction] = {
    val scanStart = System.nanoTime()
    // ---- read target (with each row's file) and source, once each
    val index = new DriverStateFileIndex(spark, targetFileIndex.path, state, Nil)
    val targetPlan = buildTargetPlanWithIndex(spark, index, Nil)
    val targetAttrs = targetPlan.output
    val targetDF = SparkSessionCompat.datasetOfRows(spark, targetPlan).select((targetAttrs.map(a => InMemoryRewrite.quotedCol(a.name)) :+ col("_metadata.file_path")): _*)
    val targetRows = targetDF.queryExecution.executedPlan.executeCollect()
    val sourceAttrs = source.output
    val sourceRows = SparkSessionCompat.datasetOfRows(spark, source).queryExecution.executedPlan.executeCollect()
    metrics("numSourceRows").set(sourceRows.length.toLong)

    val n = targetAttrs.size
    val fileOfRow: Array[String] = targetRows.map(r => InMemoryRewrite.uriFileKey(r.getUTF8String(n).toString))
    val tRows: Array[InternalRow] = targetRows.map { r =>
      val values = new Array[Any](n)
      var i = 0
      while (i < n) { values(i) = if (r.isNullAt(i)) null else r.get(i, targetAttrs(i).dataType); i += 1 }
      new GenericInternalRow(values)
    }
    val nullTarget = new GenericInternalRow(n)
    val nullSource = new GenericInternalRow(sourceAttrs.size)
    val joinedAttrs = targetAttrs ++ sourceAttrs
    def bind(e: Expression): Expression = BindReferences.bindReference(e, joinedAttrs)
    def predicate(e: Option[Expression]): InternalRow => Boolean = e match {
      case None | Some(Literal.TrueLiteral) => _ => true
      case Some(c) =>
        val p = Predicate.createInterpreted(bind(c))
        p.initialize(0)
        row => p.eval(row)
    }

    // ---- matches: hash join on the condition's equi-join keys, residual evaluated per pair
    val (targetKeys, sourceKeys, residual) = equiJoinKeys(targetAttrs, sourceAttrs)
    val residualPredicate = predicate(residual)
    val joined = new JoinedRow
    val matches: Array[mutable.ArrayBuffer[Int]] = Array.fill(tRows.length)(mutable.ArrayBuffer.empty[Int])
    val sourceMatched = new Array[Boolean](sourceRows.length)
    if (targetKeys.nonEmpty) {
      val tKey = InterpretedUnsafeProjection.createProjection(targetKeys.map(k => BindReferences.bindReference(k, targetAttrs)))
      val sKey = InterpretedUnsafeProjection.createProjection(sourceKeys.map(k => BindReferences.bindReference(k, sourceAttrs)))
      tKey.initialize(0)
      sKey.initialize(0)
      val byKey = mutable.HashMap.empty[UnsafeRow, mutable.ArrayBuffer[Int]]
      tRows.indices.foreach { t =>
        val k = tKey(tRows(t))
        if (!k.anyNull) byKey.getOrElseUpdate(k.copy(), mutable.ArrayBuffer.empty[Int]) += t
      }
      sourceRows.indices.foreach { s =>
        val k = sKey(sourceRows(s))
        if (!k.anyNull) byKey.get(k).foreach(_.foreach { t =>
          if (residualPredicate(joined(tRows(t), sourceRows(s)))) { matches(t) += s; sourceMatched(s) = true }
        })
      }
    } else {
      val full = predicate(Some(condition))
      for (t <- tRows.indices; s <- sourceRows.indices) {
        if (full(joined(tRows(t), sourceRows(s)))) { matches(t) += s; sourceMatched(s) = true }
      }
    }

    // ---- Delta's rules: multiple matches, touched files
    val insertOnly = matchedClauses.isEmpty && notMatchedBySourceClauses.isEmpty
    if (!insertOnly && matches.exists(_.size > 1) && !isOnlyOneUnconditionalDelete) {
      throw DeltaErrors.multipleSourceRowMatchingTargetRowInMergeException(spark)
    }
    val matchedConditions = matchedClauses.map(c => predicate(c.condition))
    val bySourceConditions = notMatchedBySourceClauses.map(c => predicate(c.condition))
    val anyMatchedClauseApplies: (Int, Int) => Boolean = (t, s) => {
      val row = joined(tRows(t), sourceRows(s))
      matchedConditions.exists(_(row))
    }
    val anyBySourceClauseApplies: Int => Boolean = t => {
      val row = joined(tRows(t), nullSource)
      bySourceConditions.exists(_(row))
    }
    val touchedFiles: Set[String] =
      if (insertOnly) Set.empty
      else if (notMatchedBySourceClauses.nonEmpty)
        tRows.indices.filter { t =>
          if (matches(t).nonEmpty) matches(t).exists(s => anyMatchedClauseApplies(t, s))
          else anyBySourceClauseApplies(t)
        }.map(fileOfRow).toSet
      else if (isMatchedOnly) tRows.indices.filter(t => matches(t).exists(s => anyMatchedClauseApplies(t, s))).map(fileOfRow).toSet
      else tRows.indices.filter(t => matches(t).nonEmpty).map(fileOfRow).toSet
    metrics("scanTimeMs").set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - scanStart))

    // ---- apply clauses
    val rewriteStart = System.nanoTime()
    val out = mutable.ArrayBuffer.empty[InternalRow]
    def counter(name: String): Unit = metrics(name) += 1
    val matched = matchedClauses.map(c => (c, predicate(c.condition), projection(c, joinedAttrs)))
    val bySource = notMatchedBySourceClauses.map(c => (c, predicate(c.condition), projection(c, joinedAttrs)))
    val inserts = notMatchedClauses.map(c => (c, predicate(c.condition), projection(c, joinedAttrs)))

    tRows.indices.filter(t => touchedFiles.contains(fileOfRow(t))).foreach { t =>
      val ms = matches(t)
      if (ms.nonEmpty) {
        val row = joined(tRows(t), sourceRows(ms.head))
        matched.find(_._2(row)) match {
          case Some((_: DeltaMergeIntoMatchedUpdateClause, _, Some(p))) =>
            out += p(row).copy(); counter("numTargetRowsUpdated"); counter("numTargetRowsMatchedUpdated")
          case Some((_: DeltaMergeIntoMatchedDeleteClause, _, _)) =>
            counter("numTargetRowsDeleted"); counter("numTargetRowsMatchedDeleted")
          case _ => out += tRows(t); counter("numTargetRowsCopied")
        }
      } else {
        val row = joined(tRows(t), nullSource)
        bySource.find(_._2(row)) match {
          case Some((_: DeltaMergeIntoNotMatchedBySourceUpdateClause, _, Some(p))) =>
            out += p(row).copy(); counter("numTargetRowsUpdated"); counter("numTargetRowsNotMatchedBySourceUpdated")
          case Some((_: DeltaMergeIntoNotMatchedBySourceDeleteClause, _, _)) =>
            counter("numTargetRowsDeleted"); counter("numTargetRowsNotMatchedBySourceDeleted")
          case _ => out += tRows(t); counter("numTargetRowsCopied")
        }
      }
    }
    if (inserts.nonEmpty) sourceRows.indices.filterNot(sourceMatched).foreach { s =>
      val row = joined(nullTarget, sourceRows(s))
      inserts.find(_._2(row)).flatMap(_._3).foreach { p => out += p(row).copy(); counter("numTargetRowsInserted") }
    }

    // ---- write rewritten + inserted rows, remove touched files
    val removedAdds = state.files.filter(f => touchedFiles.contains(InMemoryRewrite.fileKey(index.absolutePath(f.path))))
    if (removedAdds.size != touchedFiles.size) {
      throw new IllegalStateException(
        s"sparky MERGE: touched ${touchedFiles.size} file(s) but matched ${removedAdds.size} AddFile(s) in table state")
    }
    val removed = removedAdds.map(_.removeWithTimestamp(System.currentTimeMillis(), dataChange = true))
    val added =
      if (out.isEmpty) Nil
      else writeFiles(spark, txn, SparkSessionCompat.datasetOfRows(spark, LocalRelation(targetAttrs.map(_.asInstanceOf[Attribute]), out.toSeq)))
    val (removedBytes, removedPartitions) = MergeIntoCommandBase.totalBytesAndDistinctPartitionValues(removedAdds)
    val (addedBytes, addedPartitions) = MergeIntoCommandBase.totalBytesAndDistinctPartitionValues(added)
    val (_, afterSkippingPartitions) = MergeIntoCommandBase.totalBytesAndDistinctPartitionValues(state.files)
    metrics("numTargetFilesBeforeSkipping") += state.numOfFiles
    metrics("numTargetBytesBeforeSkipping") += state.sizeInBytes
    metrics("numTargetFilesAfterSkipping") += state.numOfFiles
    metrics("numTargetBytesAfterSkipping") += state.sizeInBytes
    metrics("numTargetPartitionsAfterSkipping") += afterSkippingPartitions
    metrics("numTargetFilesRemoved") += removed.size
    metrics("numTargetBytesRemoved") += removedBytes
    metrics("numTargetPartitionsRemovedFrom") += removedPartitions
    metrics("numTargetFilesAdded") += added.count(_.isInstanceOf[AddFile])
    metrics("numTargetChangeFilesAdded") += 0
    metrics("numTargetBytesAdded") += addedBytes
    metrics("numTargetPartitionsAddedTo") += addedPartitions
    metrics("rewriteTimeMs").set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - rewriteStart))
    added ++ removed
  }

  /** Projection of an UPDATE/INSERT clause's resolved actions (one expression per target column). */
  private def projection(clause: DeltaMergeIntoClause, attrs: Seq[Attribute]): Option[InternalRow => InternalRow] =
    clause match {
      case _: DeltaMergeIntoMatchedDeleteClause | _: DeltaMergeIntoNotMatchedBySourceDeleteClause => None
      case c =>
        val p = new InterpretedMutableProjection(c.resolvedActions.map(a => BindReferences.bindReference(a.expr, attrs)))
        p.initialize(0)
        Some(row => p(row))
    }

  /**
   * Splits the merge condition into equi-join keys (target expression = source expression, of types
   * whose binary form defines equality) and the remaining predicate.
   */
  private def equiJoinKeys(targetAttrs: Seq[Attribute], sourceAttrs: Seq[Attribute])
      : (Seq[Expression], Seq[Expression], Option[Expression]) = {
    val t = org.apache.spark.sql.catalyst.expressions.AttributeSet(targetAttrs)
    val s = org.apache.spark.sql.catalyst.expressions.AttributeSet(sourceAttrs)
    def hashable(e: Expression) = e.dataType match {
      case BooleanType | ByteType | ShortType | IntegerType | LongType | DateType | TimestampType | TimestampNTZType | BinaryType => true
      case st: StringType => SparkSessionCompat.supportsBinaryEquality(st)
      case _ => false
    }
    val keys = mutable.ArrayBuffer.empty[(Expression, Expression)]
    val rest = mutable.ArrayBuffer.empty[Expression]
    splitConjunctivePredicates(condition).foreach {
      case EqualTo(l, r) if hashable(l) && l.dataType == r.dataType && l.deterministic && r.deterministic &&
          l.references.nonEmpty && r.references.nonEmpty &&
          l.references.subsetOf(t) && r.references.subsetOf(s) => keys += (l -> r)
      case EqualTo(l, r) if hashable(l) && l.dataType == r.dataType && l.deterministic && r.deterministic &&
          l.references.nonEmpty && r.references.nonEmpty &&
          l.references.subsetOf(s) && r.references.subsetOf(t) => keys += (r -> l)
      case other => rest += other
    }
    (keys.map(_._1).toSeq, keys.map(_._2).toSeq, rest.reduceLeftOption(org.apache.spark.sql.catalyst.expressions.And))
  }

  /** Delta's `commitAndRecordStats` (private there), with the actions computed in memory. */
  private def commit(spark: SparkSession, txn: OptimisticTransaction, mergeActions: Seq[FileAction], startTime: Long): Unit = {
    compatSetOperationNumSourceRowsMetric()
    metrics("executionTimeMs").set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTime))
    txn.registerSQLMetrics(spark, metrics)
    val finalActions = createSetTransaction(spark, targetDeltaLog).toSeq ++ mergeActions
    val numRecordsStats = NumRecordsStats.fromActions(finalActions)
    val operation = DeltaOperations.Merge(
      predicate = Option(condition),
      matchedPredicates = matchedClauses.map(DeltaOperations.MergePredicate(_)),
      notMatchedPredicates = notMatchedClauses.map(DeltaOperations.MergePredicate(_)),
      notMatchedBySourcePredicates = notMatchedBySourceClauses.map(DeltaOperations.MergePredicate(_)))
    compatValidateNumRecords(finalActions, numRecordsStats, operation, txn.deltaLog)
    val commitVersion = txn.commitIfNeeded(
      actions = finalActions, op = operation, tags = RowTracking.addPreservedRowTrackingTagIfNotSet(txn.snapshot))
    val stats = collectMergeStats(txn, MergeIntoMaterializeSourceReason.NOT_MATERIALIZED_AUTO, commitVersion, numRecordsStats)
    recordDeltaEvent(targetDeltaLog, "delta.dml.merge.stats", data = stats)
  }
}

@com.bitsofbigdata.sparky.InternalApi
object InMemoryMergeCommand {
  val Enabled  = com.bitsofbigdata.sparky.SparkyOptions.DELTA_IN_MEMORY_DML_ENABLED

  /** Counters for tests and benchmarks (shared by all in-memory DML commands). */
  def runs: java.util.concurrent.atomic.AtomicLong = InMemoryRewrite.runs
  def fallbacks: java.util.concurrent.atomic.AtomicLong = InMemoryRewrite.fallbacks

  /** Why the last in-memory DML command fell back to Delta's (tests, diagnostics). */
  def lastFallbackReason: Option[String] = InMemoryRewrite.lastFallbackReason

  private[sparky] def unsupportedReason(
      spark: SparkSession,
      cmd: InMemoryMergeCommand,
      snapshot: org.apache.spark.sql.delta.Snapshot): Option[String] = {
    def columns(st: StructType) = st.fields.map(f => (f.name, f.dataType)).toSeq
    // Delta always passes the post-merge schema; it is an evolution only if it differs
    if (cmd.migratedSchema.exists(m => columns(m) != columns(cmd.target.schema))) Some("schema evolution")
    else if (cmd.trackHighWaterMarks.nonEmpty) Some("identity column high-water marks")
    else InMemoryRewrite.unsupportedReason(spark, snapshot,
      cmd.condition +: (cmd.matchedClauses ++ cmd.notMatchedClauses ++ cmd.notMatchedBySourceClauses).flatMap(c =>
        c.condition.toSeq ++ c.actions))
  }

  def enabled(spark: SparkSession): Boolean = spark.sessionState.conf.getConfString(Enabled, "false").toBoolean

  def from(m: MergeIntoCommand): InMemoryMergeCommand =
    InMemoryMergeCommand(m.source, m.target, m.catalogTable, m.targetFileIndex, m.condition, m.matchedClauses,
      m.notMatchedClauses, m.notMatchedBySourceClauses, m.migratedSchema, m.trackHighWaterMarks, m.schemaEvolutionEnabled)
}
