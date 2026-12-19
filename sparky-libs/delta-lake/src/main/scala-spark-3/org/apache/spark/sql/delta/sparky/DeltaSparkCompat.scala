package org.apache.spark.sql.delta.sparky

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, NumRecordsStats, Snapshot, SnapshotDescriptor}
import org.apache.spark.sql.delta.actions.{Action, InMemoryLogReplay, Metadata, Protocol}
import org.apache.spark.sql.delta.commands.MergeIntoCommandBase
import org.apache.spark.sql.delta.files.TahoeLogFileIndex

private[sparky] object DeltaSparkCompat {
  private lazy val protocolField = {
    val f = classOf[InMemoryLogReplay].getDeclaredField("currentProtocolVersion")
    f.setAccessible(true)
    f
  }
  private lazy val metadataField = {
    val f = classOf[InMemoryLogReplay].getDeclaredField("currentMetaData")
    f.setAccessible(true)
    f
  }

  def updateLog(index: TahoeLogFileIndex): Snapshot =
    index.deltaLog.update(stalenessAcceptable = true)

  def newInMemoryLogReplay(): InMemoryLogReplay =
    new InMemoryLogReplay(Long.MinValue, None)

  def replayProtocol(replay: InMemoryLogReplay): Protocol =
    protocolField.get(replay).asInstanceOf[Protocol]

  def replayMetadata(replay: InMemoryLogReplay): Metadata =
    metadataField.get(replay).asInstanceOf[Metadata]

  def validateTxnNumRecords(
      spark: SparkSession,
      actions: Seq[Action],
      operation: String,
      valid: (Long, Long) => Boolean): Unit = ()
}

private[sparky] trait DriverTableStatePathsCompat extends SnapshotDescriptor {
  def deltaLog: DeltaLog
  def logPath: Path = deltaLog.logPath
  def dataPath: Path = deltaLog.dataPath
}

private[sparky] trait InMemoryMergeCompat { self: MergeIntoCommandBase =>
  protected def compatSetOperationNumSourceRowsMetric(): Unit = ()

  protected def compatValidateNumRecords(
      finalActions: Seq[Action],
      numRecordsStats: NumRecordsStats,
      operation: DeltaOperations.Merge,
      deltaLog: DeltaLog): Unit = ()
}
