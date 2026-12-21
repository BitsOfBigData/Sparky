package org.apache.spark.sql.delta.sparky

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{And, AttributeReference, BoundReference, Expression, Predicate, SubqueryExpression}
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.delta.files.TahoeFileIndexWithSnapshotDescriptor

/**
 * Files of a Delta table version served from [[DriverTableState]] (driver-side log replay) instead
 * of the `Snapshot`'s state reconstruction. Partition filters are evaluated on the driver
 * (interpreted predicates over the typed partition values); data filters are left to the scan.
 * No data skipping: unit-test tables have a handful of files.
 */
@com.bitsofbigdata.sparky.InternalApi
class DriverStateFileIndex(
    spark: SparkSession,
    path: Path,
    val state: DriverTableState,
    tablePartitionFilters: Seq[Expression])
  extends TahoeFileIndexWithSnapshotDescriptor(spark, state.deltaLog, path, state) {

  override def matchingFiles(partitionFilters: Seq[Expression], dataFilters: Seq[Expression]): Seq[AddFile] = {
    val filters = (tablePartitionFilters ++ partitionFilters).filterNot(SubqueryExpression.hasSubquery)
    if (filters.isEmpty) state.files
    else {
      val resolver = spark.sessionState.conf.resolver
      val fields = partitionSchema.fields
      val evaluable = filters.filter { f =>
        f.references.forall(a => fields.exists(field => resolver(field.name, a.name)))
      }
      if (evaluable.isEmpty) state.files
      else {
        val bound = evaluable.reduceLeft(And).transform {
          case a: AttributeReference =>
            val i = fields.indexWhere(f => resolver(f.name, a.name))
            if (i < 0) throw new IllegalStateException(s"sparky: partition filter on non-partition column ${a.name}")
            BoundReference(i, fields(i).dataType, fields(i).nullable)
        }
        val predicate = Predicate.createInterpreted(bound)
        predicate.initialize(0)
        state.files.filter(f => predicate.eval(getPartitionValuesRow(f.partitionValues)))
      }
    }
  }

  override def inputFiles: Array[String] =
    matchingFiles(Nil, Nil).map(f => absolutePath(f.path).toString).toArray
  override def refresh(): Unit = {}
  override def sizeInBytes: Long = state.sizeInBytes

  override def equals(other: Any): Boolean = other match {
    case o: DriverStateFileIndex =>
      o.path == path && o.state.version == state.version && o.state.deltaLog.dataPath == state.deltaLog.dataPath &&
        o.tablePartitionFiltersForEquality == tablePartitionFilters
    case _ => false
  }
  override def hashCode(): Int = (path, state.version, tablePartitionFilters).hashCode()
  private def tablePartitionFiltersForEquality: Seq[Expression] = tablePartitionFilters
}
