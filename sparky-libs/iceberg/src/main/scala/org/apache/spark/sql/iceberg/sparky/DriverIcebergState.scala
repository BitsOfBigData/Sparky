package org.apache.spark.sql.iceberg.sparky

import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

import scala.collection.mutable
import scala.util.control.NonFatal

import org.apache.iceberg.{BaseMetadataTable, DataFile, FileFormat, Schema, Snapshot, Table}
import org.apache.iceberg.parquet.Parquet
import org.apache.iceberg.spark.{SparkSchemaUtil, SparkUtil}
import org.apache.iceberg.spark.data.SparkParquetReaders
import org.apache.iceberg.spark.source.SparkTable
import org.apache.iceberg.util.PartitionUtil
import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, GenericInternalRow}
import org.apache.spark.sql.types.{LongType, StringType, StructType}
import org.apache.spark.unsafe.types.UTF8String

/**
 * Driver-side cache and direct Parquet reader for small immutable Iceberg snapshots.
 *
 * Every Iceberg snapshot is immutable and uniquely identified by `(table.uuid, snapshotId,
 * schemaId)`. Reading a small Parquet snapshot directly on the driver via Iceberg's own
 * `SparkParquetReaders` and `PartitionUtil.constantsMap` preserves field-ID mapping, schema
 * evolution (renamed/added/dropped/promoted columns) and hidden/identity partitioning, while
 * skipping Spark scan jobs and repeated Parquet/Avro reads on cache hits.
 *
 * Tables with delete files (merge-on-read), non-Parquet files (Avro/ORC), metadata tables, or
 * total size above `maxBytes` return `None` and fall back to Iceberg's native reader.
 */
@com.bitsofbigdata.sparky.InternalApi
object DriverIcebergState extends Logging {

  @com.bitsofbigdata.sparky.InternalApi
  final case class SnapshotKey(tableUuid: UUID, snapshotId: Long, schemaId: Int)

  @com.bitsofbigdata.sparky.InternalApi
  final case class SnapshotData(
      schema: Schema,
      sparkType: StructType,
      files: IndexedSeq[(DataFile, IndexedSeq[InternalRow])]) {
    lazy val allRows: IndexedSeq[InternalRow] = files.flatMap(_._2)
    def dataFiles: IndexedSeq[DataFile] = files.map(_._1)
    def totalBytes: Long = files.iterator.map(_._1.fileSizeInBytes()).sum
  }

  private val MaxCachedSnapshots = 512
  private val cache = new ConcurrentHashMap[SnapshotKey, SnapshotData]()

  /** Counters for tests and diagnostics. */
  val hits: AtomicLong      = new AtomicLong(0)
  val misses: AtomicLong    = new AtomicLong(0)
  val fallbacks: AtomicLong = new AtomicLong(0)

  def clearCache(): Unit = cache.clear()

  def resetCounters(): Unit = {
    hits.set(0)
    misses.set(0)
    fallbacks.set(0)
  }

  def isMetadataTable(table: Table): Boolean = table.isInstanceOf[BaseMetadataTable]

  /**
   * Resolves the target snapshot for `st`, refreshing the table when reading the current snapshot
   * or a branch (not pinned to an explicit time-travel spec).
   */
  def resolveSnapshot(st: SparkTable, isTimeTravel: Boolean, refresh: Boolean): Option[Snapshot] = {
    val table = st.table()
    if (isTimeTravel && st.snapshotId() != null) {
      Option(table.snapshot(st.snapshotId().longValue()))
    } else {
      if (refresh) table.refresh()
      Option(st.branch()) match {
        case Some(b) => Option(table.snapshot(b))
        case None    => Option(table.currentSnapshot())
      }
    }
  }

  /**
   * Reads (or retrieves from cache) the rows of `snapshot` for `table` in `schema` order.
   * Returns `None` when the snapshot is ineligible (delete files, non-Parquet, exceeds `maxBytes`).
   */
  def readSnapshot(
      table: Table,
      snapshotOpt: Option[Snapshot],
      schema: Schema,
      maxBytes: Long): Option[SnapshotData] = {
    if (isMetadataTable(table)) return None
    val sparkType = SparkSchemaUtil.convert(schema)
    snapshotOpt match {
      case None =>
        Some(SnapshotData(schema, sparkType, IndexedSeq.empty))
      case Some(snapshot) =>
        val summary = snapshot.summary()
        if (summary != null) {
          val delFiles = Option(summary.get("total-delete-files")).flatMap(s => scala.util.Try(s.toLong).toOption).getOrElse(0L)
          if (delFiles > 0L) {
            fallbacks.incrementAndGet()
            return None
          }
          val totalSize = Option(summary.get("total-files-size")).flatMap(s => scala.util.Try(s.toLong).toOption)
          if (totalSize.exists(_ > maxBytes)) {
            fallbacks.incrementAndGet()
            return None
          }
        }

        val key = SnapshotKey(table.uuid(), snapshot.snapshotId(), schema.schemaId())
        val existing = cache.get(key)
        if (existing != null) {
          hits.incrementAndGet()
          return Some(existing)
        }

        misses.incrementAndGet()
        readSnapshotFromDisk(table, snapshot, schema, sparkType, maxBytes).map { data =>
          put(key, data)
          data
        }
    }
  }

  /** Populates the cache immediately after a driver-side commit so subsequent reads hit memory. */
  def putSnapshot(
      table: Table,
      snapshotId: Long,
      schema: Schema,
      files: IndexedSeq[(DataFile, IndexedSeq[InternalRow])]): Unit = {
    val sparkType = SparkSchemaUtil.convert(schema)
    put(SnapshotKey(table.uuid(), snapshotId, schema.schemaId()), SnapshotData(schema, sparkType, files))
  }

  /** Looks up an already-cached snapshot without reading from disk. */
  def getCached(table: Table, snapshotId: Long, schemaId: Int): Option[SnapshotData] =
    Option(cache.get(SnapshotKey(table.uuid(), snapshotId, schemaId)))

  private def put(key: SnapshotKey, data: SnapshotData): Unit = {
    if (cache.size() >= MaxCachedSnapshots) cache.clear()
    cache.put(key, data)
  }

  private def readSnapshotFromDisk(
      table: Table,
      snapshot: Snapshot,
      schema: Schema,
      sparkType: StructType,
      maxBytes: Long): Option[SnapshotData] = {
    val tasks = table.newScan().useSnapshot(snapshot.snapshotId()).project(schema).planFiles()
    try {
      var seenBytes = 0L
      val fileRows = mutable.ArrayBuffer.empty[(DataFile, IndexedSeq[InternalRow])]
      val it = tasks.iterator()
      while (it.hasNext) {
        val task = it.next()
        if (!task.deletes().isEmpty || task.file().format() != FileFormat.PARQUET) {
          fallbacks.incrementAndGet()
          return None
        }
        seenBytes += task.file().fileSizeInBytes()
        if (seenBytes > maxBytes) {
          fallbacks.incrementAndGet()
          return None
        }
        val constants: java.util.Map[java.lang.Integer, _] =
          PartitionUtil.constantsMap(task, (t, v) => SparkUtil.internalToSpark(t, v))
        val inputFile = table.io().newInputFile(task.file().location())
        val reader = Parquet.read(inputFile)
          .project(schema)
          .createReaderFunc(fileSchema => SparkParquetReaders.buildReader(schema, fileSchema, constants))
          .build[InternalRow]()
        val rows = mutable.ArrayBuffer.empty[InternalRow]
        try {
          val rit = reader.iterator()
          while (rit.hasNext) {
            rows += rit.next().copy()
          }
        } finally {
          reader.close()
        }
        fileRows += (task.file() -> rows.toIndexedSeq)
      }
      Some(SnapshotData(schema, sparkType, fileRows.toIndexedSeq))
    } catch {
      case NonFatal(e) =>
        logDebug(s"sparky-iceberg: falling back to Iceberg scan for ${table.name()}: ${e.getMessage}")
        fallbacks.incrementAndGet()
        None
    } finally {
      tasks.close()
    }
  }

  /**
   * Projects `data` (stored in `data.sparkType` order) onto `output` attributes.
   * When `allowRowMeta` is true (used by in-memory DML over `RowLevelOperationTable`), `_file`
   * and `_pos` metadata columns are populated from each `(DataFile, rowIndex)`. Any unknown or
   * type-mismatched attribute returns `None` so the caller falls back to Iceberg.
   */
  def projectToOutput(
      data: SnapshotData,
      output: Seq[Attribute],
      caseSensitive: Boolean,
      allowRowMeta: Boolean): Option[Seq[InternalRow]] = {
    val fields = data.sparkType.fields
    val byName: Map[String, Int] = fields.zipWithIndex.map { case (f, i) =>
      (if (caseSensitive) f.name else f.name.toLowerCase(java.util.Locale.ROOT)) -> i
    }.toMap

    // Fast path: exact schema match, zero-copy.
    if (output.length == fields.length && output.indices.forall { i =>
        val a = output(i)
        val f = fields(i)
        val sameName = if (caseSensitive) a.name == f.name else a.name.equalsIgnoreCase(f.name)
        sameName && a.dataType == f.dataType
      }) {
      return Some(data.allRows)
    }

    // Build mapping: >= 0 => data column index, -1 => _file, -2 => _pos
    val ordinals = new Array[Int](output.length)
    var i = 0
    while (i < output.length) {
      val a = output(i)
      val key = if (caseSensitive) a.name else a.name.toLowerCase(java.util.Locale.ROOT)
      byName.get(key) match {
        case Some(idx) if fields(idx).dataType == a.dataType =>
          ordinals(i) = idx
        case None if allowRowMeta && a.name == "_file" && a.dataType == StringType =>
          ordinals(i) = -1
        case None if allowRowMeta && a.name == "_pos" && a.dataType == LongType =>
          ordinals(i) = -2
        case _ =>
          return None
      }
      i += 1
    }

    val out = mutable.ArrayBuffer.empty[InternalRow]
    val arity = output.length
    val types = output.map(_.dataType).toArray
    data.files.foreach { case (df, rows) =>
      val fileUtf8 = UTF8String.fromString(df.location())
      var pos = 0L
      rows.foreach { row =>
        val values = new Array[Any](arity)
        var j = 0
        while (j < arity) {
          val ord = ordinals(j)
          if (ord >= 0) {
            values(j) = if (row.isNullAt(ord)) null else row.get(ord, types(j))
          } else if (ord == -1) {
            values(j) = fileUtf8
          } else {
            values(j) = pos
          }
          j += 1
        }
        out += new GenericInternalRow(values)
        pos += 1L
      }
    }
    Some(out.toSeq)
  }
}
