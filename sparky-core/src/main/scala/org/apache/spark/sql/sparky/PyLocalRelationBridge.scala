package org.apache.spark.sql.sparky

import java.util.{List => JList}
import net.razorvine.pickle.Unpickler
import org.apache.spark.api.python.SerDeUtil
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.plans.logical.LocalRelation
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.classic.{Dataset => ClassicDataset, SparkSession => ClassicSparkSession}
import org.apache.spark.sql.execution.python.EvaluatePython
import org.apache.spark.sql.types.{DataType, StructType}

/**
 * Builds a JVM [[LocalRelation]] DataFrame directly from pickled PySpark internal rows,
 * avoiding `ParallelCollectionRDD` temp files, `PythonRDD` daemon socket round-trips,
 * and per-action Pyrolite unpickling.
 *
 * Placed in `org.apache.spark.sql.sparky` for `private[spark]` / `private[sql]` access to
 * [[SerDeUtil]] and `Dataset.ofRows`.
 */
object PyLocalRelationBridge {

  private lazy val initialized: Unit = {
    SerDeUtil.initialize()
    EvaluatePython.registerPicklers()
  }

  /**
   * Unpickles a Python list/tuple of internal rows (already converted via `StructType.toInternal`)
   * and returns a [[LocalRelation]]-backed DataFrame with `schemaJson`.
   *
   * Passing `null` or an empty byte array produces an empty [[LocalRelation]] with the given schema.
   */
  def fromPickledRows(
      spark: SparkSession,
      pickledRows: Array[Byte],
      schemaJson: String
  ): DataFrame = {
    initialized
    val schema = DataType.fromJson(schemaJson).asInstanceOf[StructType]
    val attrs = DataTypeUtils.toAttributes(schema)
    val rows: Seq[InternalRow] =
      if (pickledRows == null || pickledRows.isEmpty) {
        Seq.empty
      } else {
        val unpickler = new Unpickler()
        val decoded = unpickler.loads(pickledRows)
        val fromJava = EvaluatePython.makeFromJava(schema)
        toInternalRows(decoded, fromJava)
      }
    val classicSpark = spark.asInstanceOf[ClassicSparkSession]
    ClassicDataset.ofRows(classicSpark, LocalRelation(attrs, rows))
  }

  private def toInternalRows(
      decoded: AnyRef,
      fromJava: Any => Any
  ): Seq[InternalRow] = {
    val buf = Seq.newBuilder[InternalRow]
    decoded match {
      case list: JList[_] =>
        val it = list.iterator()
        while (it.hasNext) {
          buf += convertRow(it.next(), fromJava)
        }
      case arr: Array[AnyRef] =>
        var i = 0
        while (i < arr.length) {
          buf += convertRow(arr(i), fromJava)
          i += 1
        }
      case other =>
        throw new IllegalArgumentException(
          s"Expected pickled list/array of rows, got ${if (other == null) "null" else other.getClass.getName}"
        )
    }
    buf.result()
  }

  private def convertRow(elem: Any, fromJava: Any => Any): InternalRow = {
    val asArray: Any = elem match {
      case a: Array[AnyRef] => a
      case l: JList[_]      => l.toArray
      case other            => other
    }
    fromJava(asArray).asInstanceOf[InternalRow].copy()
  }
}
