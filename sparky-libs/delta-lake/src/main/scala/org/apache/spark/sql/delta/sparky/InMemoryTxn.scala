package org.apache.spark.sql.delta.sparky

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaErrors
import org.apache.spark.sql.delta.sources.DeltaSQLConf

/** Delta's idempotent-DML check (txnAppId/txnVersion), with the txn versions of the driver-side state. */
private[sparky] object InMemoryTxn {

  /**
   * Delta's `hasBeenExecuted` for session settings (`spark.databricks.delta.write.txnAppId/txnVersion`),
   * reading the table's txn versions from [[DriverTableState]] instead of the snapshot (whose
   * `transactions` reconstruct the state with Spark queries).
   */
  def alreadyExecuted(spark: SparkSession, state: DriverTableState): Boolean = {
    val conf = spark.sessionState.conf
    (conf.getConf(DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_VERSION), conf.getConf(DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_APP_ID)) match {
      case (Some(version), Some(appId)) =>
        val done = state.transactions.getOrElse(appId, -1L) >= version
        if (done && conf.getConf(DeltaSQLConf.DELTA_IDEMPOTENT_DML_AUTO_RESET_ENABLED)) {
          conf.unsetConf(DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_VERSION)
        }
        done
      case (None, None) => false
      case _ =>
        throw DeltaErrors.invalidIdempotentWritesOptionsException(
          "Both spark.databricks.delta.write.txnAppId and spark.databricks.delta.write.txnVersion must be " +
            "specified for idempotent Delta writes")
    }
  }

  /**
   * Delta's record-count validation of UPDATE (`added == removed`) and DELETE (`added <= removed`),
   * from the file statistics of the actions (private in Delta's commands).
   */
  def validateNumRecords(spark: SparkSession, actions: Seq[org.apache.spark.sql.delta.actions.Action],
      operation: String, valid: (Long, Long) => Boolean): Unit = {
    val stats = org.apache.spark.sql.delta.NumRecordsStats.fromActions(actions)
    for (added <- stats.numLogicalRecordsAdded; removed <- stats.numLogicalRecordsRemoved) {
      if (!valid(added, removed) && spark.sessionState.conf.getConf(DeltaSQLConf.NUM_RECORDS_VALIDATION_ENABLED)) {
        throw DeltaErrors.numRecordsMismatch(operation = operation, added, removed)
      }
    }
  }
}
