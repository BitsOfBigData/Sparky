package org.apache.spark.sql.iceberg.sparky

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BindReferences, InterpretedUnsafeProjection}
import org.apache.spark.sql.catalyst.plans.logical.ReplaceData

private[sparky] object IcebergRowProjectionCompat {
  def projectReplaceDataRows(r: ReplaceData, rawRows: IndexedSeq[InternalRow]): IndexedSeq[InternalRow] = {
    val proj = InterpretedUnsafeProjection.createProjection(
      BindReferences.bindReferences(r.dataInput, r.query.output))
    rawRows.iterator.map(row => proj(row).copy()).toIndexedSeq
  }
}
