package org.apache.spark.sql.delta.sparky

import java.net.URI

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, BindReferences, Expression, GenericInternalRow, Literal, Predicate, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan}
import org.apache.spark.sql.delta.{ColumnWithDefaultExprUtils, DeltaConfigs, DeltaTableUtils, NoMapping, OptimisticTransaction, RowTracking, Snapshot}
import org.apache.spark.sql.sparky.SparkSessionCompat
import org.apache.spark.sql.delta.actions.{AddFile, FileAction}
import org.apache.spark.sql.delta.commands.DeletionVectorUtils
import org.apache.spark.sql.functions.col

/**
 * Shared machinery of nano's in-memory DML (MERGE, UPDATE, DELETE): which tables qualify, one
 * scan of the target with each row's file, interpreted predicates, and writing rows through the
 * transaction.
 */
private[sparky] object InMemoryRewrite {

  val MaxBytes = com.bitsofbigdata.sparky.SparkyOptions.DELTA_IN_MEMORY_DML_MAX_BYTES

  def maxBytes(spark: SparkSession): Long =
    spark.sessionState.conf.getConfString(MaxBytes, (64L * 1024 * 1024).toString).toLong

  def classic(spark: SparkSession): SparkSessionCompat.ClassicSession = SparkSessionCompat.requireClassic(spark)

  /** Why a table / command cannot use the in-memory path (None: it can). */
  def unsupportedReason(spark: SparkSession, snapshot: Snapshot, expressions: Seq[Expression]): Option[String] = {
    val metadata = snapshot.metadata
    lazy val state = DriverTableState.of(snapshot)
    if (DeltaConfigs.CHANGE_DATA_FEED.fromMetaData(metadata)) Some("change data feed")
    else if (metadata.columnMappingMode != NoMapping) Some("column mapping")
    else if (RowTracking.isEnabled(snapshot.protocol, metadata)) Some("row tracking")
    else if (DeletionVectorUtils.deletionVectorsWritable(snapshot)) Some("deletion vectors")
    else if (ColumnWithDefaultExprUtils.hasIdentityColumn(metadata.schema)) Some("identity column")
    else if (expressions.exists(SubqueryExpression.hasSubquery)) Some("subquery in a condition")
    else if (state.isEmpty) Some("no driver-side state (checkpoint in the log segment)")
    else if (state.exists(_.files.exists(_.deletionVector != null))) Some("files with deletion vectors")
    else if (state.exists(_.sizeInBytes > maxBytes(spark))) Some(s"table larger than $MaxBytes")
    else None
  }

  /** Target rows (target columns only) with the file each comes from (as [[fileKey]]). */
  @com.bitsofbigdata.sparky.InternalApi
  final case class Scan(rows: Array[InternalRow], files: Array[String], index: DriverStateFileIndex) {
    /** The table's files whose key is in `keys`, verifying every touched key resolves to an AddFile. */
    def filesFor(keys: Set[String]): Seq[AddFile] = {
      val matched = index.state.files.filter(f => keys.contains(fileKey(index.absolutePath(f.path))))
      if (matched.size != keys.size) {
        throw new IllegalStateException(
          s"sparky: touched ${keys.size} file(s) during in-memory DML but matched ${matched.size} AddFile(s) in table state")
      }
      matched
    }
  }

  /** Quotes a top-level column name so dots, spaces and backticks resolve as a single column. */
  def quotedCol(name: String): org.apache.spark.sql.Column =
    col(s"`${name.replace("`", "``")}`")

  def scan(spark: SparkSession, target: LogicalPlan, path: Path, state: DriverTableState, files: Seq[AddFile]): Scan = {
    val index = new DriverStateFileIndex(spark, path, state.copy(files = files.toIndexedSeq), Nil)
    val plan = DeltaTableUtils.replaceFileIndex(target, index)
    val attrs = plan.output
    val df = SparkSessionCompat.datasetOfRows(spark, plan).select((attrs.map(a => quotedCol(a.name)) :+ col("_metadata.file_path")): _*)
    val collected = df.queryExecution.executedPlan.executeCollect()
    val n = attrs.size
    val rows = collected.map { r =>
      val values = new Array[Any](n)
      var i = 0
      while (i < n) { values(i) = if (r.isNullAt(i)) null else r.get(i, attrs(i).dataType); i += 1 }
      new GenericInternalRow(values): InternalRow
    }
    Scan(rows, collected.map(r => uriFileKey(r.getUTF8String(n).toString)), new DriverStateFileIndex(spark, path, state, Nil))
  }

  /** Comparable decoded path key for an `AddFile` resolved via `index.absolutePath(f.path)`. */
  def fileKey(p: Path): String = p.toUri.getPath

  /** Comparable decoded path key for `_metadata.file_path` (which is URI-encoded by Spark). */
  def uriFileKey(p: String): String =
    try new Path(new URI(p)).toUri.getPath
    catch { case _: java.net.URISyntaxException => new Path(p).toUri.getPath }

  /** An interpreted predicate over rows of `attrs` (absent condition: always true). */
  def predicate(condition: Option[Expression], attrs: Seq[Attribute]): InternalRow => Boolean = condition match {
    case None | Some(Literal.TrueLiteral) => _ => true
    case Some(c) =>
      val p = Predicate.createInterpreted(BindReferences.bindReference(c, attrs))
      p.initialize(0)
      row => p.eval(row)
  }

  /** Writes `rows` (target columns) through the transaction: Delta's writer, invariants, stats. */
  def write(spark: SparkSession, txn: OptimisticTransaction, attrs: Seq[Attribute], rows: Seq[InternalRow]): Seq[FileAction] =
    if (rows.isEmpty) Nil
    else txn.writeFiles(SparkSessionCompat.datasetOfRows(spark, LocalRelation(attrs, rows)))

  /** Counter for tests and benchmarks: in-memory DML commands executed / fallen back. */
  val runs      = new java.util.concurrent.atomic.AtomicLong()
  val fallbacks = new java.util.concurrent.atomic.AtomicLong()
  @volatile var lastFallbackReason: Option[String] = None
}
