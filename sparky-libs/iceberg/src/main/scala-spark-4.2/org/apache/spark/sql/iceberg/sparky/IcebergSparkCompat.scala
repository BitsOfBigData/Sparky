package org.apache.spark.sql.iceberg.sparky

import org.apache.iceberg.{Schema, Snapshot, Table}
import org.apache.iceberg.spark.source.SparkTable
import org.apache.spark.sql.catalyst.plans.logical.{AppendData, OverwriteByExpression, ReplaceData}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation

private[sparky] object IcebergSparkCompat {
  def resolveSchema(st: SparkTable, table: Table, snapOpt: Option[Snapshot]): Schema =
    Option(st.icebergSchema()).getOrElse(table.schema())

  def isTimeTravel(rel: DataSourceV2Relation, st: SparkTable): Boolean =
    rel.timeTravelSpec.isDefined

  def hasSchemaEvolution(r: ReplaceData): Boolean = r.schemaEvolutionEnabled
  def hasSchemaEvolution(a: AppendData): Boolean = a.withSchemaEvolution
  def hasSchemaEvolution(o: OverwriteByExpression): Boolean = o.withSchemaEvolution
}
