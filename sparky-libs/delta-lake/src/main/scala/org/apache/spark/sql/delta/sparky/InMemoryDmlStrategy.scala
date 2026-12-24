package org.apache.spark.sql.delta.sparky

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.commands.{DeleteCommand, MergeIntoCommand, UpdateCommand}
import org.apache.spark.sql.delta.sources.DeltaDataSource
import org.apache.spark.sql.execution.{SparkPlan, SparkStrategy}
import org.apache.spark.sql.execution.command.ExecutedCommandExec
import org.apache.spark.sql.execution.datasources.SaveIntoDataSourceCommand

/**
 * Plans Delta's MERGE, UPDATE and DELETE commands as nano's in-memory ones
 * ([[InMemoryMergeCommand]], [[InMemoryUpdateCommand]], [[InMemoryDeleteCommand]]) when
 * `spark.sparky.delta.inMemoryDml.enabled` is on; each falls back to Delta's own command
 * for what it does not support.
 */
@com.bitsofbigdata.sparky.InternalApi
case class InMemoryDmlStrategy(session: SparkSession) extends SparkStrategy {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case m: MergeIntoCommand if InMemoryMergeCommand.enabled(session) =>
      ExecutedCommandExec(InMemoryMergeCommand.from(m)) :: Nil
    case u: UpdateCommand if InMemoryMergeCommand.enabled(session) =>
      ExecutedCommandExec(InMemoryUpdateCommand(u.tahoeFileIndex, u.catalogTable, u.target, u.updateExpressions, u.condition)) :: Nil
    case d: DeleteCommand if InMemoryMergeCommand.enabled(session) =>
      ExecutedCommandExec(InMemoryDeleteCommand(d.deltaLog, d.catalogTable, d.target, d.condition)) :: Nil
    case w: SaveIntoDataSourceCommand if w.dataSource.getClass == classOf[DeltaDataSource] &&
        DriverTxnWrite.supports(w.options) && DriverTxnWrite.enabled(session) =>
      ExecutedCommandExec(w.copy(dataSource = new DriverTxnDataSource)) :: Nil
    case _ => Nil
  }
}
