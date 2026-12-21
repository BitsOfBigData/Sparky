package org.apache.spark.sql.delta.sparky

import java.util.concurrent.ConcurrentHashMap

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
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
@com.bitsofbigdata.sparky.InternalApi
final case class DriverTableState(
    deltaLog: DeltaLog,
    version: Long,
    protocol: Protocol,
    metadata: Metadata,
    files: IndexedSeq[AddFile],
    setTransactions: Seq[SetTransaction],
    domainMetadata: Seq[DomainMetadata]) extends DriverTableStatePathsCompat {

  lazy val sizeInBytes: Long = files.iterator.map(_.size).sum
  def numOfFiles: Long = files.size.toLong
  lazy val transactions: Map[String, Long] = setTransactions.map(t => t.appId -> t.version).toMap

  override protected[delta] def numOfFilesIfKnown: Option[Long] = Some(numOfFiles)
  override protected[delta] def sizeInBytesIfKnown: Option[Long] = Some(sizeInBytes)
}

@com.bitsofbigdata.sparky.InternalApi
object DriverTableState {

  /** Identity of commit 0 + table metadata id, so a recreated table at the same path never reuses an old replay. */
  private final case class TableIdentity(commit0Mtime: Long, commit0Len: Long, metadataId: String)

  /** Cached replay state (no DeltaLog reference retained so stopped sessions can be GC'd). */
  private final case class CachedSnapshot(
      version: Long,
      protocol: Protocol,
      metadata: Metadata,
      files: IndexedSeq[AddFile],
      transactions: Seq[SetTransaction],
      domainMetadatas: Seq[DomainMetadata]) {
    def toState(deltaLog: DeltaLog): DriverTableState =
      DriverTableState(deltaLog, version, protocol, metadata, files, transactions, domainMetadatas)
  }

  /** Replay of one table, advanced commit by commit; guarded by its own lock. */
  private final class Replay(
      val identity: TableIdentity,
      val replay: InMemoryLogReplay,
      @volatile var version: Long,
      @volatile var snapshot: CachedSnapshot)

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

    val commit0 = deltas.head._2
    val identity = TableIdentity(commit0.getModificationTime, commit0.getLen, snapshot.metadata.id)
    val key = snapshot.deltaLog.logPath
    val cached = replays.get(key)
    val hit: Option[DriverTableState] =
      if (cached != null && cached.identity == identity) cached.synchronized {
        if (cached.version == snapshot.version && cached.snapshot.metadata == snapshot.metadata)
          Some(cached.snapshot.toState(snapshot.deltaLog))
        else if (cached.version < snapshot.version) {
          try {
            advance(snapshot, cached, deltas.filter(_._1 > cached.version))
            Some(cached.snapshot.toState(snapshot.deltaLog))
          } catch {
            case e: Throwable =>
              // Drop partially advanced replay so future calls rebuild cleanly from commit 0.
              replays.remove(key, cached)
              throw e
          }
        } else None
      } else None
    if (hit.isDefined) return hit
    // First use, recreated table at same path, or time-travel to an older version: replay from 0.
    val fresh = new Replay(identity, DeltaSparkCompat.newInMemoryLogReplay(), -1L, null)
    advance(snapshot, fresh, deltas)
    replays.compute(key, (_, existing) => {
      if (existing == null || existing.identity != identity || existing.version <= fresh.version) fresh
      else existing
    })
    Some(fresh.snapshot.toState(snapshot.deltaLog))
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
    r.snapshot = CachedSnapshot(
      r.version,
      DeltaSparkCompat.replayProtocol(r.replay),
      DeltaSparkCompat.replayMetadata(r.replay),
      r.replay.allFiles.toIndexedSeq,
      r.replay.getTransactions.toSeq,
      r.replay.getDomainMetadatas.toSeq)
  }
}
