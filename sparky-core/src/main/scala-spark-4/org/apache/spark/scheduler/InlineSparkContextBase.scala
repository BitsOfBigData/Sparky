package org.apache.spark.scheduler

import org.apache.spark.SparkConf

/** Base of `InlineSparkContext` for Spark 4.x: job cancellation also reaches inline jobs. */
@com.bitsofbigdata.sparky.InternalApi
abstract class InlineSparkContextBase(config: SparkConf) extends LeanSparkContext(config) {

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
