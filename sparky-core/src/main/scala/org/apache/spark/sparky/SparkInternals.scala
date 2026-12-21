package org.apache.spark.sparky

import org.apache.spark.SparkContext

/** Access to `private[spark]` members needed by sparky. Kept minimal on purpose. */
@com.bitsofbigdata.sparky.InternalApi
object SparkInternals {

  /** Blocks until every event posted so far has reached the listeners. */
  def waitForListenerBus(sc: SparkContext, timeoutMillis: Long = 10000L): Unit =
    sc.listenerBus.waitUntilEmpty(timeoutMillis)

  /** The running SparkContext of this JVM, if any. */
  def activeContext: Option[SparkContext] = SparkContext.getActive

  /** True if `sc` has session-isolated files, archives, or jars registered under `uuid`. */
  def hasSessionArtifacts(sc: SparkContext, uuid: String): Boolean =
    sc.addedFiles.get(uuid).exists(_.nonEmpty) ||
      sc.addedArchives.get(uuid).exists(_.nonEmpty) ||
      sc.addedJars.get(uuid).exists(_.nonEmpty)
}
