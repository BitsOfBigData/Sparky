package com.bitsofbigdata.sparky

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

import scala.jdk.CollectionConverters._

import org.apache.spark.SparkContext
import org.apache.spark.sparky.SparkInternals
import org.apache.spark.scheduler.{InlineJob, SparkListener, SparkListenerEvent, SparkListenerJobEnd, SparkListenerJobStart, SparkListenerStageCompleted, SparkListenerTaskEnd}

/**
 * Counts of scheduler work, used by tests (structure assertions) and the benchmark.
 * `multiStageJobs`: jobs whose DAG has more than one stage, i.e. jobs with a shuffle left. (Jobs
 * can also have zero stages: Delta runs jobs over empty RDDs, so `stages == jobs` is no check.)
 */
final case class JobCounts(jobs: Long, stages: Long, tasks: Long, multiStageJobs: Long = 0, inlineJobs: Long = 0) {
  def -(other: JobCounts): JobCounts =
    JobCounts(jobs - other.jobs, stages - other.stages, tasks - other.tasks, multiStageJobs - other.multiStageJobs,
      inlineJobs - other.inlineJobs)

  /** Jobs that went through the DAGScheduler (not run inline). */
  def schedulerJobs: Long = jobs - inlineJobs
}

/** One finished job: where it was started from and how long it took (submission to end). */
final case class JobTrace(jobId: Int, description: String, durationMs: Long, stages: Int)

/**
 * SparkListener counting started jobs, completed (i.e. actually executed, not skipped) stages and
 * finished tasks. `snapshot()` drains the listener bus first, so counts are exact.
 *
 * `measure` counts only the work of its body: jobs submitted from the calling thread, or from
 * threads it starts (e.g. a streaming query started in the body), found by a Spark local property
 * that those jobs carry. Work of other threads, such as tests running at the same time on the same
 * SparkContext, is not counted.
 */
final class JobStats private (sc: SparkContext) extends SparkListener {
  private val jobs   = new AtomicLong()
  private val stages = new AtomicLong()
  private val tasks  = new AtomicLong()
  private val multiStage = new AtomicLong()
  private val inline = new AtomicLong()

  private val started = new ConcurrentHashMap[Int, (Long, String, Int)]()

  /** Counters of running `measure` calls by scope id, and the scopes of their stages. */
  private final class Scoped {
    val jobs, stages, tasks, multiStage, inline = new AtomicLong()
    def counts: JobCounts = JobCounts(jobs.get(), stages.get(), tasks.get(), multiStage.get(), inline.get())
  }
  private val scopes = new ConcurrentHashMap[String, Scoped]()
  private val stageScopes = new ConcurrentHashMap[Int, Seq[Scoped]]()

  private def scopesOf(props: java.util.Properties): Seq[Scoped] =
    Option(props).flatMap(p => Option(p.getProperty(JobStats.ScopeProperty))).toSeq
      .flatMap(_.split(',')).flatMap(id => Option(scopes.get(id)))
  private val traces  = new java.util.concurrent.ConcurrentLinkedQueue[JobTrace]()

  override def onJobStart(e: SparkListenerJobStart): Unit = {
    jobs.incrementAndGet()
    if (e.stageInfos.size > 1) multiStage.incrementAndGet()
    val scoped = scopesOf(e.properties)
    scoped.foreach { s =>
      s.jobs.incrementAndGet()
      if (e.stageInfos.size > 1) s.multiStage.incrementAndGet()
    }
    if (scoped.nonEmpty) e.stageInfos.foreach(si => stageScopes.put(si.stageId, scoped))
    val props = Option(e.properties)
    val desc = props.flatMap(p => Option(p.getProperty("spark.job.description")))
      .orElse(props.flatMap(p => Option(p.getProperty("callSite.short"))))
      .getOrElse("?")
    started.put(e.jobId, (e.time, desc, e.stageInfos.size))
  }

  override def onJobEnd(e: SparkListenerJobEnd): Unit =
    Option(started.remove(e.jobId)).foreach { case (t, desc, stageCount) =>
      traces.add(JobTrace(e.jobId, desc, e.time - t, stageCount))
      while (traces.size() > 1000) traces.poll()
    }
  /** Inline jobs (InlineSparkContext) count as one job with one stage and their tasks. */
  override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
    case e: InlineJob =>
      jobs.incrementAndGet()
      stages.incrementAndGet()
      tasks.addAndGet(e.numTasks.toLong)
      inline.incrementAndGet()
      scopesOf(e.properties).foreach { s =>
        s.jobs.incrementAndGet(); s.stages.incrementAndGet(); s.tasks.addAndGet(e.numTasks.toLong); s.inline.incrementAndGet()
      }
      traces.add(JobTrace(e.jobId, s"[inline] ${e.description}", e.durationNs / 1000000, 1))
      while (traces.size() > 1000) traces.poll()
    case _ =>
  }

  override def onStageCompleted(e: SparkListenerStageCompleted): Unit = {
    stages.incrementAndGet()
    Option(stageScopes.remove(e.stageInfo.stageId)).foreach(_.foreach(_.stages.incrementAndGet()))
  }
  override def onTaskEnd(e: SparkListenerTaskEnd): Unit = {
    tasks.incrementAndGet()
    Option(stageScopes.get(e.stageId)).foreach(_.foreach(_.tasks.incrementAndGet()))
  }

  def snapshot(): JobCounts = {
    SparkInternals.waitForListenerBus(sc)
    JobCounts(jobs.get(), stages.get(), tasks.get(), multiStage.get(), inline.get())
  }

  /** Finished jobs (oldest first, bounded); call after `snapshot()` for a complete view. */
  def jobTraces: Seq[JobTrace] = traces.asScala.toSeq

  /**
   * Runs `body` and returns its result with the scheduler work it caused: jobs of the calling
   * thread and of threads started in `body` (nested `measure` calls count for every level).
   */
  def measure[T](body: => T): (T, JobCounts) = {
    val id = java.util.UUID.randomUUID().toString
    val scoped = new Scoped
    scopes.put(id, scoped)
    val previous = sc.getLocalProperty(JobStats.ScopeProperty)
    sc.setLocalProperty(JobStats.ScopeProperty, Option(previous).map(_ + "," + id).getOrElse(id))
    try {
      val result = body
      SparkInternals.waitForListenerBus(sc)
      (result, scoped.counts)
    } finally {
      sc.setLocalProperty(JobStats.ScopeProperty, previous)
      scopes.remove(id)
    }
  }
}

object JobStats {

  /** Local property naming the running `measure` scopes of a thread (comma-separated ids). */
  val ScopeProperty = "sparky.jobStats.scopes"

  private val shared = new java.util.WeakHashMap[SparkContext, JobStats]()

  /** One shared `JobStats` per SparkContext, attached on first use (any session, Sparky or not). */
  def of(sc: SparkContext): JobStats = shared.synchronized {
    var stats = shared.get(sc)
    if (stats == null) {
      stats = attach(sc)
      shared.put(sc, stats)
    }
    stats
  }

  /** A new listener of its own (counts from now on); prefer [[of]] to share one. */
  def attach(sc: SparkContext): JobStats = {
    val stats = new JobStats(sc)
    sc.addSparkListener(stats)
    stats
  }
}
