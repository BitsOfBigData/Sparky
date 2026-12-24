package org.apache.spark.sql.delta

/** Number of tables in Delta's own cache (package-private in Delta). */
object SparkyDeltaLogCache {
  def size: Long = DeltaLog.cacheSize
}
