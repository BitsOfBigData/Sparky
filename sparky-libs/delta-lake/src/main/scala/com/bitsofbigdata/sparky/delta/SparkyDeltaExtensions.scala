package com.bitsofbigdata.sparky.delta

import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.delta.sparky.{DriverStateReadRule, DriverTxnSinkRule, InMemoryDmlStrategy}

/**
 * Session extensions of nano-delta (register next to Delta's own:
 * `spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension,com.bitsofbigdata.sparky.delta.SparkyDeltaExtensions`).
 * Rules are inert unless switched on by [[DeltaConfGroups]] settings.
 */
@com.bitsofbigdata.sparky.InternalApi
class SparkyDeltaExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectOptimizerRule(session => new DriverStateReadRule(session))
    extensions.injectPostHocResolutionRule(session => DriverTxnSinkRule(session))
    extensions.injectPlannerStrategy(session => InMemoryDmlStrategy(session))
  }
}
