package org.apache.spark.scheduler

import org.apache.spark.SparkConf

/**
 * Base of `InlineSparkContext` for Spark 3.5 (1-arg cancelJobGroup / cancelJobsWithTag).
 */
@com.bitsofbigdata.sparky.InternalApi
abstract class InlineSparkContextBase(config: SparkConf) extends LeanSparkContext(config) {

  override def cancelJobGroup(groupId: String): Unit = {
    InlineJobRunner.cancelJobGroup(groupId, s"part of cancelled job group $groupId")
    super.cancelJobGroup(groupId)
  }

  override def cancelJobsWithTag(tag: String): Unit = {
    InlineJobRunner.cancelJobsWithTag(tag, s"part of cancelled job tag $tag")
    super.cancelJobsWithTag(tag)
  }
}
