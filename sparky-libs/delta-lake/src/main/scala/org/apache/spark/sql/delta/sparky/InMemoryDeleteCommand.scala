package org.apache.spark.sql.delta.sparky

import java.util.concurrent.TimeUnit

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Expression}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, DeltaTableUtils, RowTracking}
import org.apache.spark.sql.delta.actions.{Action, AddFile}
import org.apache.spark.sql.delta.commands.{DeleteCommand, DeleteCommandMetrics, DeltaCommand}
import org.apache.spark.sql.delta.commands.MergeIntoCommandBase.totalBytesAndDistinctPartitionValues
import org.apache.spark.sql.execution.command.LeafRunnableCommand
import org.apache.spark.sql.types.LongType

/**
 * nano's DELETE for small tables: Delta's `DeleteCommand` semantics and commit (same metrics,
 * operation, idempotency, returned row count), without its Spark jobs:
 *  - no condition, or a condition on partition columns only: whole files are removed (no scan),
 *    files selected on the driver, deleted rows counted from file statistics, as in Delta;
 *  - otherwise one scan: files with a row matching the condition are rewritten without those
 *    rows (rows where the condition is false or null are kept).
 * Unsupported tables use Delta's command.
 */
@com.bitsofbigdata.sparky.InternalApi
case class InMemoryDeleteCommand(
    deltaLog: DeltaLog,
    catalogTable: Option[CatalogTable],
    target: LogicalPlan,
    condition: Option[Expression])
  extends LeafRunnableCommand with DeltaCommand with DeleteCommandMetrics {

  override val output: Seq[Attribute] = Seq(AttributeReference("num_affected_rows", LongType)())

  override lazy val metrics = createMetrics

  override def run(spark: SparkSession): Seq[Row] = {
    var fallbackReason: Option[String] = None
    val ran = recordDeltaOperation(deltaLog, "delta.dml.delete") {
      val ran = deltaLog.withNewTransaction(catalogTable) { txn =>
        val reason = InMemoryRewrite.unsupportedReason(spark, txn.snapshot, condition.toSeq)
        InMemoryRewrite.lastFallbackReason = reason
        if (reason.isDefined) {
          fallbackReason = reason
          false
        } else {
          DeltaLog.assertRemovable(txn.snapshot)
          val state = DriverTableState.of(txn.snapshot).getOrElse(
            throw new IllegalStateException(s"sparky DELETE: no driver-side state for version ${txn.snapshot.version}"))
          val skip = InMemoryTxn.alreadyExecuted(spark, state)
          if (!skip) {
            txn.readWholeTable()
            InMemoryRewrite.runs.incrementAndGet()
            val actions = performDelete(spark, txn, state)
            val operation = DeltaOperations.Delete(condition.toSeq)
            InMemoryTxn.validateNumRecords(spark, actions, "DELETE", _ <= _)
            txn.commitIfNeeded(actions = actions, op = operation,
              tags = RowTracking.addPreservedRowTrackingTagIfNotSet(txn.snapshot))
          }
          !skip
        }
      }
      if (ran) InMemoryRewrite.classic(spark).sharedState.cacheManager.recacheByPlan(InMemoryRewrite.classic(spark), target)
      ran
    }
    if (fallbackReason.isDefined) {
      InMemoryRewrite.fallbacks.incrementAndGet()
      return DeleteCommand(deltaLog, catalogTable, target, condition).run(spark)
    }
    if (!ran) Seq.empty
    else if (metrics("numRemovedFiles").value > 0 && metrics("numDeletedRows").value == 0) Seq(Row(-1L))
    else Seq(Row(metrics("numDeletedRows").value))
  }

  private def performDelete(
      spark: SparkSession,
      txn: org.apache.spark.sql.delta.OptimisticTransaction,
      state: DriverTableState): Seq[Action] = {
    val startTime = System.nanoTime()
    val partitioned = txn.metadata.partitionColumns.nonEmpty
    val index = new DriverStateFileIndex(spark, deltaLog.dataPath, state, Nil)
    val (metadataPredicates, dataPredicates) = condition match {
      case None       => (Nil, Nil)
      case Some(cond) => DeltaTableUtils.splitMetadataAndDataPredicates(cond, txn.metadata.partitionColumns, spark)
    }
    metrics("numFilesBeforeSkipping").set(state.numOfFiles)
    metrics("numBytesBeforeSkipping").set(state.sizeInBytes)
    val candidates = index.matchingFiles(metadataPredicates, Nil)
    val (candidateBytes, candidatePartitions) = totalBytesAndDistinctPartitionValues(candidates)
    metrics("numFilesAfterSkipping").set(candidates.size.toLong)
    metrics("numBytesAfterSkipping").set(candidateBytes)
    if (partitioned) metrics("numPartitionsAfterSkipping").set(candidatePartitions)

    val actions: Seq[Action] =
      if (dataPredicates.isEmpty) {
        // whole files: Delta's metadata-only delete
        metrics("scanTimeMs").set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTime))
        metrics("numRemovedFiles").set(candidates.size.toLong)
        metrics("numRemovedBytes").set(candidateBytes)
        getDeletedRowsFromAddFilesAndUpdateMetrics(candidates)
        if (partitioned) {
          metrics("numPartitionsRemovedFrom").set(candidatePartitions)
          metrics("numPartitionsAddedTo").set(0)
        }
        val now = System.currentTimeMillis()
        candidates.map(_.removeWithTimestamp(now))
      } else {
        val scan = InMemoryRewrite.scan(spark, target, deltaLog.dataPath, state, candidates)
        val matches = InMemoryRewrite.predicate(condition, target.output)
        val deleted = scan.rows.indices.filter(i => matches(scan.rows(i))).toSet
        val touched = deleted.map(scan.files)
        metrics("scanTimeMs").set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTime))
        metrics("numRemovedFiles").set(touched.size.toLong)
        if (touched.isEmpty) {
          if (partitioned) {
            metrics("numPartitionsRemovedFrom").set(0)
            metrics("numPartitionsAddedTo").set(0)
          }
          Nil
        } else {
          val kept = scan.rows.indices.filter(i => touched.contains(scan.files(i)) && !deleted.contains(i)).map(scan.rows)
          val added = InMemoryRewrite.write(spark, txn, target.output, kept)
          val removedAdds = scan.filesFor(touched)
          val (removedBytes, removedPartitions) = totalBytesAndDistinctPartitionValues(removedAdds)
          val (addedBytes, addedPartitions) = totalBytesAndDistinctPartitionValues(added)
          metrics("numAddedFiles").set(added.count(_.isInstanceOf[AddFile]).toLong)
          metrics("numAddedBytes").set(addedBytes)
          metrics("numRemovedBytes").set(removedBytes)
          if (partitioned) {
            metrics("numPartitionsRemovedFrom").set(removedPartitions)
            metrics("numPartitionsAddedTo").set(addedPartitions)
          }
          metrics("numDeletedRows").set(deleted.size.toLong)
          metrics("numTouchedRows").set((kept.size + deleted.size).toLong)
          metrics("numCopiedRows").set(kept.size.toLong)
          metrics("rewriteTimeMs").set(
            TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTime) - metrics("scanTimeMs").value)
          val now = System.currentTimeMillis()
          removedAdds.map(_.removeWithTimestamp(now)) ++ added
        }
      }
    metrics("executionTimeMs").set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTime))
    txn.registerSQLMetrics(spark, metrics)
    sendDriverMetrics(spark, metrics)
    // as Delta: the idempotency marker only when something is deleted
    if (actions.nonEmpty) createSetTransaction(spark, deltaLog).toSeq ++ actions else Nil
  }
}
