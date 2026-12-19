package org.apache.spark.sql.iceberg.sparky

import org.apache.iceberg.{Schema, Snapshot, Table}
import org.apache.iceberg.spark.source.SparkTable
import org.apache.spark.sql.catalyst.plans.logical.{AppendData, OverwriteByExpression, ReplaceData}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation

private[sparky] object IcebergSparkCompat {
  def resolveSchema(st: SparkTable, table: Table, snapOpt: Option[Snapshot]): Schema =
    snapOpt
      .flatMap(s => Option(s.schemaId()).flatMap(id => Option(table.schemas().get(id))))
      .getOrElse(table.schema())

  def isTimeTravel(rel: DataSourceV2Relation, st: SparkTable): Boolean =
    rel.timeTravelSpec.isDefined

  def hasSchemaEvolution(r: ReplaceData): Boolean = false
  def hasSchemaEvolution(a: AppendData): Boolean = false
  def hasSchemaEvolution(o: OverwriteByExpression): Boolean = false
}
