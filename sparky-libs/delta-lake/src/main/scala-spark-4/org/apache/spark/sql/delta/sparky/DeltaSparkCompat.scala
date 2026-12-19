package org.apache.spark.sql.delta.sparky

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{DeltaErrors, DeltaLog, DeltaOperations, NumRecordsStats, Snapshot, SnapshotDescriptor}
import org.apache.spark.sql.delta.actions.{Action, InMemoryLogReplay, Metadata, Protocol}
import org.apache.spark.sql.delta.commands.MergeIntoCommandBase
import org.apache.spark.sql.delta.files.TahoeLogFileIndex
import org.apache.spark.sql.delta.sources.DeltaSQLConf

private[sparky] object DeltaSparkCompat {
  def updateLog(index: TahoeLogFileIndex): Snapshot =
    index.deltaLog.update(stalenessAcceptable = true, catalogTableOpt = index.catalogTableOpt)

  def newInMemoryLogReplay(): InMemoryLogReplay =
    new InMemoryLogReplay(None, None)

  def replayProtocol(replay: InMemoryLogReplay): Protocol =
    replay.getProtocol.orNull

  def replayMetadata(replay: InMemoryLogReplay): Metadata =
    replay.getMetadata.orNull

  def validateTxnNumRecords(
      spark: SparkSession,
      actions: Seq[Action],
      operation: String,
      valid: (Long, Long) => Boolean): Unit = {
    val stats = NumRecordsStats.fromActions(actions)
    for (added <- stats.numLogicalRecordsAdded; removed <- stats.numLogicalRecordsRemoved) {
      if (!valid(added, removed) && spark.sessionState.conf.getConf(DeltaSQLConf.NUM_RECORDS_VALIDATION_ENABLED)) {
        throw DeltaErrors.numRecordsMismatch(operation = operation, added, removed)
      }
    }
  }
}

private[sparky] trait DriverTableStatePathsCompat extends SnapshotDescriptor {
  def deltaLog: DeltaLog
  override def logPath: Path = deltaLog.logPath
  override def dataPath: Path = deltaLog.dataPath
}

private[sparky] trait InMemoryMergeCompat { self: MergeIntoCommandBase =>
  protected def compatSetOperationNumSourceRowsMetric(): Unit =
    setOperationNumSourceRowsMetric()

  protected def compatValidateNumRecords(
      finalActions: Seq[Action],
      numRecordsStats: NumRecordsStats,
      operation: DeltaOperations.Merge,
      deltaLog: DeltaLog): Unit =
    validateNumRecords(finalActions, numRecordsStats, operation, deltaLog)
}
