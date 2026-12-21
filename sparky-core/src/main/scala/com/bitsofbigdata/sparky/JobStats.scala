package com.bitsofbigdata.sparky

import java.lang.ref.WeakReference
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue}
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}

import com.bitsofbigdata.sparky.internal.JavaCompat._

import org.apache.spark.SparkContext
import org.apache.spark.sparky.SparkInternals
import org.apache.spark.scheduler.{InlineJob, SparkListener, SparkListenerEvent, SparkListenerJobEnd, SparkListenerJobStart, SparkListenerStageCompleted, SparkListenerTaskEnd}

/**
 * Counts of scheduler work, used by tests (structure assertions) and the benchmark.
 * `multiStageJobs`: jobs whose DAG has more than one stage, i.e. jobs with a shuffle left. (Jobs
 * can also have zero stages: Delta runs jobs over empty RDDs, so `stages == jobs` is no check.)
 */
@com.bitsofbigdata.sparky.Experimental
final case class JobCounts(jobs: Long, stages: Long, tasks: Long, multiStageJobs: Long = 0, inlineJobs: Long = 0) {
  def -(other: JobCounts): JobCounts =
    JobCounts(jobs - other.jobs, stages - other.stages, tasks - other.tasks, multiStageJobs - other.multiStageJobs,
      inlineJobs - other.inlineJobs)

  /** Jobs that went through the DAGScheduler (not run inline). */
  def schedulerJobs: Long = jobs - inlineJobs
}

/** One finished job: where it was started from and how long it took (submission to end). */
@com.bitsofbigdata.sparky.Experimental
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
@com.bitsofbigdata.sparky.Experimental
final class JobStats private (scRef: WeakReference[SparkContext]) extends SparkListener {
  private val jobs   = new AtomicLong()
  private val stages = new AtomicLong()
  private val tasks  = new AtomicLong()
  private val multiStage = new AtomicLong()
  private val inline = new AtomicLong()

  private def sc: SparkContext = Option(scRef.get()).getOrElse(
    throw new IllegalStateException("sparky: SparkContext associated with this JobStats has been garbage-collected"))

  private val started = new ConcurrentHashMap[Int, (Long, String, Int)]()

  /** Counters of running `measure` calls by scope id, and the scopes of their stages. */
  private final class Scoped {
    val jobs, stages, tasks, multiStage, inline = new AtomicLong()
    def counts: JobCounts = JobCounts(jobs.get(), stages.get(), tasks.get(), multiStage.get(), inline.get())
  }
  private val scopes = new ConcurrentHashMap[String, Scoped]()
  private val stageScopes = new ConcurrentHashMap[Int, java.util.Set[Scoped]]()
  private val jobStages = new ConcurrentHashMap[Int, (Seq[Int], Seq[Scoped])]()

  private def scopesOf(props: java.util.Properties): Seq[Scoped] =
    Option(props).flatMap(p => Option(p.getProperty(JobStats.ScopeProperty))).toSeq
      .flatMap(_.split(',')).flatMap(id => Option(scopes.get(id)))

  private val traces = new ConcurrentLinkedQueue[JobTrace]()
  private val traceCount = new AtomicInteger()

  private def recordTrace(trace: JobTrace): Unit = {
    traces.add(trace)
    if (traceCount.incrementAndGet() > 1000) {
      if (traces.poll() != null) traceCount.decrementAndGet()
    }
  }

  override def onJobStart(e: SparkListenerJobStart): Unit = {
    jobs.incrementAndGet()
    if (e.stageInfos.size > 1) multiStage.incrementAndGet()
    val scoped = scopesOf(e.properties)
    scoped.foreach { s =>
      s.jobs.incrementAndGet()
      if (e.stageInfos.size > 1) s.multiStage.incrementAndGet()
    }
    if (scoped.nonEmpty) {
      val stageIds = e.stageInfos.map(_.stageId)
      jobStages.put(e.jobId, (stageIds, scoped))
      stageIds.foreach { sid =>
        stageScopes.compute(sid, (_, existing) => {
          val set = if (existing == null) ConcurrentHashMap.newKeySet[Scoped]() else existing
          scoped.foreach(set.add)
          set
        })
      }
    }
    val props = Option(e.properties)
    val desc = props.flatMap(p => Option(p.getProperty("spark.job.description")))
      .orElse(props.flatMap(p => Option(p.getProperty("callSite.short"))))
      .getOrElse("?")
    started.put(e.jobId, (e.time, desc, e.stageInfos.size))
  }

  override def onJobEnd(e: SparkListenerJobEnd): Unit = {
    Option(jobStages.remove(e.jobId)).foreach { case (stageIds, scoped) =>
      stageIds.foreach { sid =>
        stageScopes.computeIfPresent(sid, (_, existing) => {
          scoped.foreach(existing.remove)
          if (existing.isEmpty) null else existing
        })
      }
    }
    Option(started.remove(e.jobId)).foreach { case (t, desc, stageCount) =>
      recordTrace(JobTrace(e.jobId, desc, e.time - t, stageCount))
    }
  }

  /** Inline jobs (InlineSparkContext) count as one job with one stage (when tasks > 0) and their tasks. */
  override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
    case e: InlineJob =>
      val stageDelta = if (e.numTasks > 0) 1L else 0L
      jobs.incrementAndGet()
      if (stageDelta > 0) stages.incrementAndGet()
      tasks.addAndGet(e.numTasks.toLong)
      inline.incrementAndGet()
      scopesOf(e.properties).foreach { s =>
        s.jobs.incrementAndGet()
        if (stageDelta > 0) s.stages.incrementAndGet()
        s.tasks.addAndGet(e.numTasks.toLong)
        s.inline.incrementAndGet()
      }
      recordTrace(JobTrace(e.jobId, s"[inline] ${e.description}", e.durationNs / 1000000, stageDelta.toInt))
    case _ =>
  }

  override def onStageCompleted(e: SparkListenerStageCompleted): Unit = {
    stages.incrementAndGet()
    Option(stageScopes.get(e.stageInfo.stageId)).foreach(_.asScala.foreach(_.stages.incrementAndGet()))
  }

  override def onTaskEnd(e: SparkListenerTaskEnd): Unit = {
    tasks.incrementAndGet()
    Option(stageScopes.get(e.stageId)).foreach(_.asScala.foreach(_.tasks.incrementAndGet()))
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

@com.bitsofbigdata.sparky.Experimental
object JobStats {

  /** Local property naming the running `measure` scopes of a thread (comma-separated ids). */
  val ScopeProperty = "sparky.jobStats.scopes"

  private val shared = new java.util.WeakHashMap[SparkContext, WeakReference[JobStats]]()

  /** One shared `JobStats` per SparkContext, attached on first use (any session, Sparky or not). */
  def of(sc: SparkContext): JobStats = shared.synchronized {
    val ref = shared.get(sc)
    var stats = if (ref != null) ref.get() else null
    if (stats == null) {
      stats = attach(sc)
      shared.put(sc, new WeakReference(stats))
    }
    stats
  }

  /** A new listener of its own (counts from now on); prefer [[of]] to share one. */
  def attach(sc: SparkContext): JobStats = {
    val stats = new JobStats(new WeakReference(sc))
    sc.addSparkListener(stats)
    stats
  }
}
