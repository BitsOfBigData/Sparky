package com.bitsofbigdata.sparky.iceberg

import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.iceberg.sparky.{DriverIcebergScanRule, InMemoryIcebergDmlRule}

/**
 * Session extensions of `sparky-iceberg` (registered next to Iceberg's own:
 * `spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,com.bitsofbigdata.sparky.iceberg.SparkyIcebergExtensions`).
 * Rules are inert unless switched on by [[IcebergConfGroups]] settings.
 */
@com.bitsofbigdata.sparky.InternalApi
class SparkyIcebergExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    // DML rule runs first so it captures untouched ReplaceData / AppendData / OverwriteByExpression
    // plans (leaving native ReplaceData intact if it needs to fall back to stock Iceberg).
    // On Spark 3.5 and 4.0, Rewrite{Update,Delete,MergeInto}Table run after postHocResolutionRules
    // in the Analyzer, so also register in the Optimizer (before V2Writes / RowLevelOperationScanPlanning).
    extensions.injectPostHocResolutionRule(session => new InMemoryIcebergDmlRule(session))
    extensions.injectPostHocResolutionRule(session => new DriverIcebergScanRule(session))
    extensions.injectOptimizerRule(session => new InMemoryIcebergDmlRule(session))
  }
}
