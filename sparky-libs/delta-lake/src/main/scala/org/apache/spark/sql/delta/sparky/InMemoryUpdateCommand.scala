package org.apache.spark.sql.delta.sparky

import java.util.concurrent.TimeUnit

import org.apache.spark.SparkContext
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, BindReferences, Expression, InterpretedMutableProjection}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, DeltaTableUtils, RowTracking}
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.delta.commands.{DeltaCommand, UpdateCommand}
import org.apache.spark.sql.delta.commands.MergeIntoCommandBase.totalBytesAndDistinctPartitionValues
import org.apache.spark.sql.delta.files.TahoeFileIndex
import org.apache.spark.sql.execution.command.LeafRunnableCommand
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.execution.metric.SQLMetrics.{createMetric, createTimingMetric}
import org.apache.spark.sql.types.LongType

/**
 * nano's UPDATE for small tables: Delta's `UpdateCommand` semantics and commit (same metrics,
 * operation, idempotency), with one scan of the table and the update evaluated in memory. Files
 * with at least one row matching the condition are rewritten (matching rows updated, the others
 * copied), as Delta does without deletion vectors. Unsupported tables use Delta's command.
 */
@com.bitsofbigdata.sparky.InternalApi
case class InMemoryUpdateCommand(
    tahoeFileIndex: TahoeFileIndex,
    catalogTable: Option[CatalogTable],
    target: LogicalPlan,
    updateExpressions: Seq[Expression],
    condition: Option[Expression])
  extends LeafRunnableCommand with DeltaCommand {

  override val output: Seq[Attribute] = Seq(AttributeReference("num_affected_rows", LongType)())

  @transient private lazy val sc: SparkContext = SparkContext.getOrCreate()

  /** Delta's UPDATE metrics (same names, same meaning). */
  override lazy val metrics: Map[String, SQLMetric] = Map[String, SQLMetric](
    "numAddedFiles" -> createMetric(sc, "number of files added."),
    "numAddedBytes" -> createMetric(sc, "number of bytes added"),
    "numRemovedFiles" -> createMetric(sc, "number of files removed."),
    "numRemovedBytes" -> createMetric(sc, "number of bytes removed"),
    "numUpdatedRows" -> createMetric(sc, "number of rows updated."),
    "numCopiedRows" -> createMetric(sc, "number of rows copied."),
    "executionTimeMs" -> createTimingMetric(sc, "time taken to execute the entire operation"),
    "scanTimeMs" -> createTimingMetric(sc, "time taken to scan the files for matches"),
    "rewriteTimeMs" -> createTimingMetric(sc, "time taken to rewrite the matched files"),
    "numAddedChangeFiles" -> createMetric(sc, "number of change data capture files generated"),
    "changeFileBytes" -> createMetric(sc, "total size of change data capture files generated"),
    "numTouchedRows" -> createMetric(sc, "number of rows touched (copied + updated)"),
    "numDeletionVectorsAdded" -> createMetric(sc, "number of deletion vectors added"),
    "numDeletionVectorsRemoved" -> createMetric(sc, "number of deletion vectors removed"),
    "numDeletionVectorsUpdated" -> createMetric(sc, "number of deletion vectors updated"))

  override def run(spark: SparkSession): Seq[Row] = {
    val deltaLog = tahoeFileIndex.deltaLog
    var fallbackReason: Option[String] = None
    val ran = recordDeltaOperation(deltaLog, "delta.dml.update") {
      val ran = deltaLog.withNewTransaction(catalogTable) { txn =>
        val reason = InMemoryRewrite.unsupportedReason(spark, txn.snapshot, condition.toSeq ++ updateExpressions)
        InMemoryRewrite.lastFallbackReason = reason
        if (reason.isDefined) {
          fallbackReason = reason
          false
        } else {
          DeltaLog.assertRemovable(txn.snapshot)
          val state = DriverTableState.of(txn.snapshot).getOrElse(
            throw new IllegalStateException(s"sparky UPDATE: no driver-side state for version ${txn.snapshot.version}"))
          val skip = InMemoryTxn.alreadyExecuted(spark, state)
          if (!skip) {
            txn.readWholeTable()
            InMemoryRewrite.runs.incrementAndGet()
            val startTime = System.nanoTime()
            val index = new DriverStateFileIndex(spark, tahoeFileIndex.path, state, Nil)
            val candidates = condition match {
              case None => state.files
              case Some(cond) =>
                val (metadataPredicates, _) = DeltaTableUtils.splitMetadataAndDataPredicates(cond, txn.metadata.partitionColumns, spark)
                index.matchingFiles(metadataPredicates, Nil)
            }
            val scan = InMemoryRewrite.scan(spark, target, tahoeFileIndex.path, state, candidates)
            val attrs = target.output
            val matches = InMemoryRewrite.predicate(condition, attrs)
            val matching = scan.rows.indices.filter(i => matches(scan.rows(i)))
            val touched = matching.map(scan.files).toSet
            metrics("scanTimeMs").set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTime))

            val rewriteStart = System.nanoTime()
            val update = new InterpretedMutableProjection(updateExpressions.map(BindReferences.bindReference(_, attrs)))
            update.initialize(0)
            val matchingSet = matching.toSet
            val out = scan.rows.indices.filter(i => touched.contains(scan.files(i))).map { i =>
              if (matchingSet.contains(i)) update(scan.rows(i)).copy() else scan.rows(i)
            }
            val added = InMemoryRewrite.write(spark, txn, attrs, out)
            val removedAdds = scan.filesFor(touched)
            val removed = removedAdds.map(_.removeWithTimestamp(System.currentTimeMillis(), dataChange = true))

            metrics("numUpdatedRows").set(matching.size.toLong)
            metrics("numTouchedRows").set(out.size.toLong)
            metrics("numCopiedRows").set((out.size - matching.size).toLong)
            metrics("numAddedFiles").set(added.count(_.isInstanceOf[AddFile]).toLong)
            metrics("numAddedBytes").set(totalBytesAndDistinctPartitionValues(added)._1)
            metrics("numRemovedFiles").set(removed.size.toLong)
            metrics("numRemovedBytes").set(totalBytesAndDistinctPartitionValues(removedAdds)._1)
            metrics("rewriteTimeMs").set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - rewriteStart))
            metrics("executionTimeMs").set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTime))
            txn.registerSQLMetrics(spark, metrics)

            val finalActions = createSetTransaction(spark, deltaLog).toSeq ++ added ++ removed
            val operation = DeltaOperations.Update(condition)
            InMemoryTxn.validateNumRecords(spark, finalActions, "UPDATE", _ == _)
            txn.commitIfNeeded(actions = finalActions, op = operation,
              tags = RowTracking.addPreservedRowTrackingTagIfNotSet(txn.snapshot))
          }
          sendDriverMetrics(spark, metrics)
          !skip
        }
      }
      if (ran) InMemoryRewrite.classic(spark).sharedState.cacheManager.recacheByPlan(InMemoryRewrite.classic(spark), target)
      ran
    }
    if (fallbackReason.isDefined) {
      InMemoryRewrite.fallbacks.incrementAndGet()
      return UpdateCommand(tahoeFileIndex, catalogTable, target, updateExpressions, condition).run(spark)
    }
    if (ran) Seq(Row(metrics("numUpdatedRows").value)) else Seq.empty
  }
}
