package org.apache.spark.sql.delta.sparky

import java.util.concurrent.atomic.AtomicLong

import scala.collection.mutable.ArrayBuffer

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession, SQLContext}
import org.apache.spark.sql.delta._
import org.apache.spark.sql.delta.commands.WriteIntoDelta
import org.apache.spark.sql.delta.sources.{DeltaDataSource, DeltaSourceUtils}
import org.apache.spark.sql.sources.BaseRelation

/**
 * Idempotent path writes (`txnAppId`/`txnVersion`, as in foreachBatch) that answer Delta's question
 * "was this batch already written?" from [[DriverTableState]] of the transaction's own snapshot,
 * instead of reconstructing the table state with Spark queries. Only a clear "no" is answered here;
 * a repeated batch, or a table without driver-side state, takes Delta's own check.
 */
@com.bitsofbigdata.sparky.InternalApi
class DriverTxnDataSource extends DeltaDataSource {
  override def createRelation(
      sqlContext: SQLContext,
      mode: SaveMode,
      parameters: Map[String, String],
      data: DataFrame): BaseRelation = {
    val spark = sqlContext.sparkSession
    val path = parameters.getOrElse("path", throw DeltaErrors.pathNotSpecifiedException)
    val partitionColumns = parameters.get(DeltaSourceUtils.PARTITIONING_COLUMNS_KEY)
      .map(DeltaDataSource.decodePartitioningColumns).getOrElse(Nil)
    val deltaLog = DeltaLog.forTable(spark, new Path(path), parameters)
    new DriverTxnWrite(deltaLog, mode, new DeltaOptions(parameters, spark.sessionState.conf), partitionColumns,
      DeltaConfigs.validateConfigurations(parameters.filter(_._1.startsWith("delta."))), data).run(spark)
    deltaLog.createRelation()
  }
}

@com.bitsofbigdata.sparky.InternalApi
class DriverTxnWrite(
    log: DeltaLog,
    saveMode: SaveMode,
    writeOptions: DeltaOptions,
    partitions: Seq[String],
    conf: Map[String, String],
    df: DataFrame) extends WriteIntoDelta(log, saveMode, writeOptions, partitions, conf, df) {

  override protected def hasBeenExecuted(
      txn: OptimisticTransaction, spark: SparkSession, options: Option[DeltaOptions]): Boolean =
    !writeOptions.txnAppId.zip(writeOptions.txnVersion).exists { case (app, version) => DriverTxnWrite.isNew(txn, app, version) } && super.hasBeenExecuted(txn, spark, options)
}

@com.bitsofbigdata.sparky.InternalApi
object DriverTxnWrite {
  val Enabled = com.bitsofbigdata.sparky.SparkyOptions.DELTA_DRIVER_TXN_ENABLED

  /** Checks answered here (tests). */
  val answered = new AtomicLong()

  def enabled(spark: SparkSession): Boolean =
    spark.sessionState.conf.getConfString(Enabled, "false").equalsIgnoreCase("true")

  /** Idempotent through writer options, and not one of the options Delta plans as another command. */
  def supports(options: Map[String, String]): Boolean = {
    val keys = options.keySet.map(_.toLowerCase(java.util.Locale.ROOT))
    Seq("path", "txnappid", "txnversion").forall(keys) && !keys.exists(_.startsWith("replace"))
  }

  // The application ids a transaction read, for Delta's conflict detection (protected in Delta).
  private lazy val readTxn = classOf[OptimisticTransaction].getMethods.find(m =>
    m.getName == "readTxn" && m.getParameterCount == 0 && classOf[ArrayBuffer[_]].isAssignableFrom(m.getReturnType))

  /** True when `version` of `appId` is certainly not in the table yet; the transaction then remembers reading `appId`. */
  private[sparky] def isNew(txn: OptimisticTransaction, appId: String, version: Long): Boolean =
    readTxn match {
      case Some(read) =>
        val state = if (txn.readVersion < 0) None else DriverTableState.of(txn.snapshot)
        val fresh = txn.readVersion < 0 || state.exists(_.transactions.getOrElse(appId, -1L) < version)
        if (fresh) {
          read.invoke(txn).asInstanceOf[ArrayBuffer[String]] += appId
          answered.incrementAndGet()
        }
        fresh
      case _ => false
    }
}
