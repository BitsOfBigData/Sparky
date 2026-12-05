package org.apache.spark.sql.delta.sparky

import java.util.concurrent.ConcurrentHashMap

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.{DeltaLog, Snapshot, SnapshotDescriptor}
import org.apache.spark.sql.delta.actions.{Action, AddFile, DomainMetadata, InMemoryLogReplay, Metadata, Protocol, RemoveFile, SetTransaction}
import org.apache.spark.sql.delta.util.FileNames

/**
 * The state of a Delta table version computed on the driver, without any Spark query: the commit
 * JSON files of the version's log segment are parsed with Delta's `Action.fromJson` and replayed
 * with Delta's own `InMemoryLogReplay`, with file paths canonicalized exactly as Delta's state
 * reconstruction does. Results are the same as `Snapshot.allFiles` / `setTransactions` /
 * `metadata` / `protocol` (checked by differential tests), at a fraction of the cost for the small
 * logs of unit tests.
 *
 * Only log segments without a checkpoint are replayed (nano tables checkpoint rarely: see
 * `DeltaConfGroups`); [[DriverTableState.of]] returns None otherwise and callers use Delta.
 */
final case class DriverTableState(
    deltaLog: DeltaLog,
    version: Long,
    protocol: Protocol,
    metadata: Metadata,
    files: IndexedSeq[AddFile],
    setTransactions: Seq[SetTransaction],
    domainMetadata: Seq[DomainMetadata]) extends SnapshotDescriptor {

  lazy val sizeInBytes: Long = files.iterator.map(_.size).sum
  def numOfFiles: Long = files.size.toLong
  lazy val transactions: Map[String, Long] = setTransactions.map(t => t.appId -> t.version).toMap

  override def logPath: Path = deltaLog.logPath
  override def dataPath: Path = deltaLog.dataPath
  override protected[delta] def numOfFilesIfKnown: Option[Long] = Some(numOfFiles)
  override protected[delta] def sizeInBytesIfKnown: Option[Long] = Some(sizeInBytes)
}

object DriverTableState {

  /** Replay of one table, advanced commit by commit; guarded by its own lock. */
  private final class Replay(val replay: InMemoryLogReplay, var version: Long, var state: DriverTableState)

  private val replays = new ConcurrentHashMap[Path, Replay]()

  /** Forgets all cached replays (tests; tables deleted and re-created at the same path). */
  def clearCache(): Unit = replays.clear()

  /**
   * The driver-side state of `snapshot`'s version, or None when its log segment starts from a
   * checkpoint (then Delta's own state reconstruction is used).
   */
  def of(snapshot: Snapshot): Option[DriverTableState] = {
    val segment = snapshot.logSegment
    val deltas = segment.deltas.filter(f => FileNames.isDeltaFile(f.getPath))
      .map(f => FileNames.deltaVersion(f.getPath) -> f).sortBy(_._1)
    if (segment.checkpointProvider.version >= 0 || snapshot.version < 0) return None
    if (deltas.map(_._1) != (0L to snapshot.version)) return None // not a complete commit history

    val key = snapshot.deltaLog.logPath
    val cached = replays.get(key)
    if (cached != null) cached.synchronized {
      if (cached.version == snapshot.version && cached.state.metadata == snapshot.metadata) return Some(cached.state)
      if (cached.version < snapshot.version) {
        advance(snapshot, cached, deltas.filter(_._1 > cached.version))
        return Some(cached.state)
      }
    }
    // first use of this table in the JVM, or an older version than cached (time travel): replay from 0
    val fresh = new Replay(new InMemoryLogReplay(None, None), -1L, null)
    advance(snapshot, fresh, deltas)
    if (cached == null || cached.version <= fresh.version) replays.put(key, fresh)
    Some(fresh.state)
  }

  private def advance(
      snapshot: Snapshot,
      r: Replay,
      commits: Seq[(Long, org.apache.hadoop.fs.FileStatus)]): Unit = {
    val deltaLog = snapshot.deltaLog
    val hadoopConf = deltaLog.newDeltaHadoopConf()
    val canonical = deltaLog.getCanonicalPathFunction(runsOnExecutors = false)
    commits.foreach { case (v, status) =>
      val actions = deltaLog.store.read(status, hadoopConf).iterator.map(Action.fromJson).map {
        // as Delta's state reconstruction outputs them: canonical paths, empty tags as null
        case a: AddFile    => a.copy(path = canonical(a.path), tags = Option(a.tags).filter(_.nonEmpty).orNull)
        case r: RemoveFile => r.copy(path = canonical(r.path), tags = Option(r.tags).filter(_.nonEmpty).orNull)
        case other         => other
      }
      r.replay.append(v, actions)
      r.version = v
    }
    r.state = DriverTableState(
      deltaLog,
      r.version,
      r.replay.getProtocol.orNull,
      r.replay.getMetadata.orNull,
      r.replay.allFiles.toIndexedSeq,
      r.replay.getTransactions.toSeq,
      r.replay.getDomainMetadatas.toSeq)
  }
}
