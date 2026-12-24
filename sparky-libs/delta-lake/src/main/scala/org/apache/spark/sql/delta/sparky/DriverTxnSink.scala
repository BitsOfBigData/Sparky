package org.apache.spark.sql.delta.sparky

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.streaming.WriteToStream
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.delta._
import org.apache.spark.sql.delta.sources.DeltaSink
import org.apache.spark.sql.streaming.OutputMode
import org.apache.spark.sql.types.{NullType, StructType}

/**
 * `writeStream.format("delta")` in append mode with [[DriverTxnWrite]]'s check instead of Delta's.
 * Writes only the plain case itself: an existing table that already has the batch's columns with the
 * same types, and a batch that is clearly new. Everything else is Delta's own `addBatch`: the first
 * batch, replays, schema changes and casts, complete mode, tables without driver-side state.
 *
 * Follows `DeltaSink.addBatchWithStatusImpl` of Delta 3.3.3 and 4.4.1; compare on Delta upgrades.
 */
@com.bitsofbigdata.sparky.InternalApi
class DriverTxnSink(sink: DeltaSink)
  extends DeltaSink(sink.sqlContext, sink.path, sink.partitionColumns, sink.outputMode, sink.options) {

  override def addBatch(batchId: Long, data: DataFrame): Unit =
    if (outputMode != OutputMode.Append() || !appendNew(batchId, data)) super.addBatch(batchId, data)

  private def appendNew(batchId: Long, data: DataFrame): Boolean = {
    val txn = DeltaLog.forTable(sqlContext.sparkSession, path).startTransaction(None)
    if (txn.readVersion < 0 || !sameColumns(data.schema, txn.metadata.schema) ||
        !DriverTxnWrite.isNew(txn, queryId, batchId)) return false

    val analyzed = data.queryExecution.analyzed
    IdentityColumn.blockExplicitIdentityColumnInsert(txn.snapshot.schema, analyzed)
    val readsTarget = analyzed.collectFirst {
      case DeltaTable(index) if index.deltaLog.isSameLogAs(txn.deltaLog) => true
    }.nonEmpty
    if (readsTarget) txn.readWholeTable()
    updateMetadata(data.sparkSession, txn, txn.metadata.schema, partitionColumns, Map.empty,
      isOverwriteMode = false, rearrangeOnly = false)
    val files = txn.writeFiles(data, Some(options))
    val info = DeltaOperations.StreamingUpdate(outputMode, queryId, batchId, options.userMetadata)
    PendingTxn(batchId, txn, info, files, Nil).commit()
    true
  }

  /** Delta would neither change the table's schema nor cast the batch. */
  private def sameColumns(data: StructType, table: StructType): Boolean = {
    val byName = table.map(f => f.name -> f.dataType).toMap
    !table.existsRecursively(_.isInstanceOf[NullType]) && data.forall(f =>
      byName.get(f.name).exists(DataTypeUtils.equalsIgnoreCaseAndNullability(f.dataType, _)))
  }
}

/** Replaces Delta's sink when a stream starts. */
@com.bitsofbigdata.sparky.InternalApi
case class DriverTxnSinkRule(session: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan match {
    case w: WriteToStream => w.sink match {
      case s: DeltaSink if s.getClass == classOf[DeltaSink] && s.catalogTable.isEmpty && DriverTxnWrite.enabled(session) =>
        w.copy(sink = new DriverTxnSink(s))
      case _ => w
    }
    case _ => plan
  }
}
