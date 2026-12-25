package org.apache.spark.sql.delta.sparky

import scala.util.control.NonFatal

import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.delta.{NoMapping, OptimisticTransaction, RowTracking}
import org.apache.spark.sql.delta.files.TahoeLogFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}

/**
 * Optimizer rule: a plain read of a Delta table's latest version (a `TahoeLogFileIndex`) gets a
 * [[DriverStateFileIndex]] over [[DriverTableState]], so neither data skipping (`PrepareDeltaScan`, which
 * runs later) nor the relation's size estimate reconstructs the table state with Spark queries.
 *
 * Kept as Delta's own index (falls back) for: time travel, reads inside an active Delta
 * transaction (DML commands track what they read), column mapping, row tracking, deletion vectors,
 * a schema that changed since analysis, log segments with a checkpoint, and when switched off
 * (`spark.sparky.delta.driverState.enabled`, default false; on in `DeltaConfGroups`).
 */
@com.bitsofbigdata.sparky.InternalApi
class DriverStateReadRule(session: SparkSession) extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan =
    if (!DriverStateReadRule.enabled(session) || OptimisticTransaction.getActive().isDefined) plan
    else plan.transformDown {
      case l: LogicalRelation => l.relation match {
        case fs: HadoopFsRelation => fs.location match {
          case index: TahoeLogFileIndex if !index.isTimeTravelQuery =>
            DriverStateReadRule.driverStateIndex(session, index)
              .map(dsi => l.copy(relation = fs.copy(location = dsi)(fs.sparkSession)))
              .getOrElse(l)
          case _ => l
        }
        case _ => l
      }
    }
}

@com.bitsofbigdata.sparky.InternalApi
object DriverStateReadRule extends Logging {
  val Enabled = com.bitsofbigdata.sparky.SparkyOptions.DELTA_DRIVER_STATE_ENABLED

  def enabled(session: SparkSession): Boolean =
    session.sessionState.conf.getConfString(Enabled, "false").toBoolean

  private[sparky] def driverStateIndex(session: SparkSession, index: TahoeLogFileIndex): Option[DriverStateFileIndex] =
    try {
      val snapshot = DeltaSparkCompat.updateLog(index)
      val usable = snapshot.metadata.schema.nonEmpty &&
        snapshot.metadata.schema == index.metadata.schema &&
        snapshot.metadata.columnMappingMode == NoMapping &&
        !RowTracking.isEnabled(snapshot.protocol, snapshot.metadata)
      if (!usable) None
      else DriverTableState.of(snapshot)
        .filterNot(_.files.exists(_.deletionVector != null))
        .map(state => new DriverStateFileIndex(session, index.path, state, index.partitionFilters))
    } catch {
      case NonFatal(e) =>
        logDebug(s"sparky: falling back to TahoeLogFileIndex for ${index.path}: ${e.getMessage}")
        None // Delta's own index reports whatever is wrong
    }
}
