package com.bitsofbigdata.sparky

import java.util.concurrent.atomic.AtomicLong

import scala.reflect.ClassTag

import org.apache.spark.{SparkConf, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.scheduler.{InlineJobRunner, InlineSparkContextBase}

/**
 * A SparkContext that runs result jobs inline on the calling thread when their lineage has no
 * shuffle (see [[InlineJobRunner]]); other jobs go to the DAGScheduler as usual. Every `runJob`
 * overload ends in the one overridden here.
 *
 * Inline execution is on unless the job's local property (or the SparkConf)
 * `spark.sparky.inline.enabled` is `false`. SQL executions copy session settings into
 * local properties, so `spark.conf.set(SparkyConf.InlineEnabled, "false")` switches it off for SQL;
 * `sc.setLocalProperty` for RDD-level jobs on the current thread.
 */
class InlineSparkContext(config: SparkConf) extends InlineSparkContextBase(config) {

  private val defaultInline = config.getBoolean(SparkyConf.InlineEnabled, defaultValue = true)
  private val strict = config.getBoolean(SparkyConf.Strict, defaultValue = false)
  private val fallbacks = new AtomicLong()

  /** Jobs that could not run inline (shuffle in the lineage, barrier) and went to the DAGScheduler. */
  def fallbackJobs: Long = fallbacks.get()

  override protected def inlineEnabled: Boolean =
    Option(getLocalProperty(SparkyConf.InlineEnabled)).map(_.toBoolean).getOrElse(defaultInline)

  override def runJob[T, U: ClassTag](
      rdd: RDD[T],
      func: (TaskContext, Iterator[T]) => U,
      partitions: Seq[Int],
      resultHandler: (Int, U) => Unit): Unit = {
    if (isStopped) throw new IllegalStateException("SparkContext has been shutdown")
    if (inlineEnabled && InlineJobRunner.canRunInline(rdd)) {
      InlineJobRunner.runJob(this, rdd, func, partitions, resultHandler)
    } else {
      if (inlineEnabled) {
        fallbacks.incrementAndGet()
        if (strict) throw new IllegalStateException(
          s"sparky (strict): job over $rdd cannot run inline (shuffle or barrier in its lineage)")
      }
      super.runJob(rdd, func, partitions, resultHandler)
    }
  }

  /**
   * The one overload that cleans (serializes to check) its closure before delegating: inline jobs
   * never serialize, so they skip the check. That saves serializing the RDD lineage and plan per
   * job, and plans keep working after inline tasks left non-serializable state in their operators
   * (e.g. `SortExec.rowSorter`), which executor tasks set only on their deserialized copies.
   */
  override def runJob[T, U: ClassTag](rdd: RDD[T], func: Iterator[T] => U, partitions: Seq[Int]): Array[U] =
    if (inlineEnabled && InlineJobRunner.canRunInline(rdd)) {
      runJob(rdd, (_: TaskContext, it: Iterator[T]) => func(it), partitions)
    } else {
      super.runJob(rdd, func, partitions)
    }

  override def cancelJobGroup(groupId: String, reason: String): Unit = {
    InlineJobRunner.cancelJobGroup(groupId, reason)
    super.cancelJobGroup(groupId, reason)
  }

  override def cancelJobGroupAndFutureJobs(groupId: String, reason: String): Unit = {
    InlineJobRunner.cancelJobGroup(groupId, reason)
    super.cancelJobGroupAndFutureJobs(groupId, reason)
  }

  override def cancelJobsWithTag(tag: String, reason: String): Unit = {
    InlineJobRunner.cancelJobsWithTag(tag, reason)
    super.cancelJobsWithTag(tag, reason)
  }

  override def cancelAllJobs(): Unit = {
    InlineJobRunner.cancelAll("cancelAllJobs")
    super.cancelAllJobs()
  }
}
