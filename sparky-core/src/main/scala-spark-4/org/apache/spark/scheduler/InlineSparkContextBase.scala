package org.apache.spark.scheduler

import org.apache.spark.{SparkConf, SparkContext}

/**
 * Base of `InlineSparkContext`, in Spark's package to reach `SparkContext.clean`: while jobs run
 * inline, closures are never serialized, so `clean` skips its serializability check. The check
 * serializes every RDD closure when the RDD is built (with the plan it references); inline tasks
 * leave per-task state in driver-side operators (e.g. `SortExec.rowSorter`, which executor tasks
 * only set on deserialized copies), so the check would fail on plans that already ran.
 */
@com.bitsofbigdata.sparky.InternalApi
abstract class InlineSparkContextBase(config: SparkConf) extends SparkContext(config) {

  /** Whether jobs started from the current thread run inline. */
  protected def inlineEnabled: Boolean

  override private[spark] def clean[F <: AnyRef](f: F, checkSerializable: Boolean = true): F =
    super.clean(f, checkSerializable && !inlineEnabled)

  override def cancelJobGroup(groupId: String, reason: String): Unit = {
    InlineJobRunner.cancelJobGroup(groupId, reason)
    super.cancelJobGroup(groupId, reason)
  }

  override def cancelJobGroupAndFutureJobs(groupId: String, reason: String): Unit = {
    InlineJobRunner.cancelJobGroupAndFutureJobs(groupId, reason)
    super.cancelJobGroupAndFutureJobs(groupId, reason)
  }

  override def cancelJobsWithTag(tag: String, reason: String): Unit = {
    InlineJobRunner.cancelJobsWithTag(tag, reason)
    super.cancelJobsWithTag(tag, reason)
  }

  override private[spark] def cancelJobsWithTagWithFuture(tag: String, reason: String): scala.concurrent.Future[Seq[ActiveJob]] = {
    InlineJobRunner.cancelJobsWithTagWithFuture(tag, reason)
    super.cancelJobsWithTagWithFuture(tag, reason)
  }
}
