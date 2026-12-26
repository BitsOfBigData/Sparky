package com.bitsofbigdata.sparky

import java.util.concurrent.atomic.AtomicLong

import scala.reflect.ClassTag

import org.apache.spark.{SparkConf, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.scheduler.{InlineJobRunner, InlineSparkContextBase, UserCode}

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
@com.bitsofbigdata.sparky.InternalApi
class InlineSparkContext(config: SparkConf) extends InlineSparkContextBase(config) {

  private val defaultInline = config.getBoolean(SparkyConf.InlineEnabled, defaultValue = true)
  private val defaultStrict = config.getBoolean(SparkyConf.Strict, defaultValue = false)
  private val defaultCopy   = config.getBoolean(SparkyConf.InlineCopyClosures, defaultValue = true)
  private val confInMemory  = config.getBoolean(SparkyOptions.INLINE_COPY_CONF_IN_MEMORY, defaultValue = true)
  private val fallbacks = new AtomicLong()

  /** Jobs that could not run inline (shuffle in the lineage, barrier) and went to the DAGScheduler. */
  def fallbackJobs: Long = fallbacks.get()

  override protected def inlineEnabled: Boolean =
    Option(getLocalProperty(SparkyConf.InlineEnabled)).map(_.toBoolean).getOrElse(defaultInline)

  /** Spark's own closures do not change driver-side objects, so only jobs with user functions pay for copies. */
  private def copyClosures(rdd: RDD[_], func: AnyRef): Boolean =
    Option(getLocalProperty(SparkyConf.InlineCopyClosures)).map(_.toBoolean).getOrElse(defaultCopy) && UserCode.isIn(rdd, func)

  private def strictEnabled: Boolean =
    Option(getLocalProperty(SparkyConf.Strict)).map(_.toBoolean).getOrElse(defaultStrict)

  override def runJob[T, U: ClassTag](
      rdd: RDD[T],
      func: (TaskContext, Iterator[T]) => U,
      partitions: Seq[Int],
      resultHandler: (Int, U) => Unit): Unit = {
    if (isStopped) throw new IllegalStateException("SparkContext has been shutdown")
    val enabled = inlineEnabled
    if (enabled && InlineJobRunner.canRunInline(rdd)) {
      InlineJobRunner.runJob(this, rdd, func, partitions, resultHandler, copyClosures(rdd, func), confInMemory)
    } else {
      if (enabled) {
        fallbacks.incrementAndGet()
        if (strictEnabled) throw new IllegalStateException(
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
  override def runJob[T, U: ClassTag](rdd: RDD[T], func: Iterator[T] => U, partitions: Seq[Int]): Array[U] = {
    if (isStopped) throw new IllegalStateException("SparkContext has been shutdown")
    if (inlineEnabled && InlineJobRunner.canRunInline(rdd)) {
      val results = new Array[U](partitions.size)
      InlineJobRunner.runJob(this, rdd, (_: TaskContext, it: Iterator[T]) => func(it), partitions,
        (index: Int, res: U) => results(index) = res, copyClosures(rdd, func), confInMemory)
      results
    } else {
      super.runJob(rdd, func, partitions)
    }
  }

  override def cancelJob(jobId: Int, reason: String): Unit = {
    InlineJobRunner.cancelJob(jobId, reason)
    super.cancelJob(jobId, reason)
  }

  override def cancelStage(stageId: Int, reason: String): Unit = {
    InlineJobRunner.cancelStage(stageId, reason)
    super.cancelStage(stageId, reason)
  }

  override def cancelAllJobs(): Unit = {
    InlineJobRunner.cancelAll("cancelAllJobs")
    super.cancelAllJobs()
  }
}
