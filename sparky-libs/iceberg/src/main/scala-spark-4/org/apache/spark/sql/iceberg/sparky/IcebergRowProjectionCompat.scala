package org.apache.spark.sql.iceberg.sparky

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.plans.logical.ReplaceData

private[sparky] object IcebergRowProjectionCompat {
  def projectReplaceDataRows(r: ReplaceData, rawRows: IndexedSeq[InternalRow]): IndexedSeq[InternalRow] = {
    val rowProj = r.projections.rowProjection
    rawRows.iterator.map { row =>
      rowProj.project(row)
      rowProj.copy()
    }.toIndexedSeq
  }
}
