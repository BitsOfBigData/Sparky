package org.apache.spark.scheduler

import java.util.Properties
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.spark.{Dependency, ShuffleDependency, SparkContext, SparkEnv, SparkException, SparkThrowable, SparkThrowableHelper, TaskContext, TaskContextImpl}
import org.apache.spark.executor.TaskMetrics
import org.apache.spark.memory.{MemoryMode, TaskMemoryManager}
import org.apache.spark.rdd.{InputFileBlockHolder, RDD}
import org.apache.spark.util.Utils

/** Posted on the listener bus for every job Sparky ran inline (no SparkListenerJobStart/End for them). */
case class InlineJob(jobId: Int, stageId: Int, numTasks: Int, durationNs: Long, description: String,
    failed: Boolean, properties: java.util.Properties = null) extends SparkListenerEvent

/**
 * Runs a result job on the calling thread, one partition after the other, instead of submitting it
 * to the DAGScheduler: no job/stage/task-set bookkeeping, no closure serialization, no task
 * scheduling, no result serialization. What a task needs from its environment is set up as the
 * executor does it (`Task.run`): a `TaskContextImpl` with the job's local properties, a task memory
 * manager, block-manager task registration, the output commit coordinator's stage state,
 * `InputFileBlockHolder`; and torn down the same way.
 *
 * Only jobs without shuffle dependencies in their lineage qualify (a shuffle needs map stages,
 * which only the DAGScheduler runs) and no barrier RDDs.
 */
object InlineJobRunner {

  // Above anything TaskSchedulerImpl hands out in a test JVM; fits in an Int for APIs that narrow it.
  private val nextTaskId = new AtomicLong(1L << 30)

  /** Running inline tasks, for cancellation: task attempt id -> (context, job properties, jobId, stageId). */
  private final case class RunningTask(context: TaskContextImpl, properties: Properties, jobId: Int, stageId: Int)
  private val running = new ConcurrentHashMap[Long, RunningTask]()

  /** Job groups and tags cancelled with `*Future*`: future inline jobs with them fail immediately. */
  private val cancelledGroups = ConcurrentHashMap.newKeySet[String]()
  private val cancelledTags   = ConcurrentHashMap.newKeySet[String]()

  /** True when `rdd`'s lineage has no shuffle dependency and no barrier RDD. */
  def canRunInline(rdd: RDD[_]): Boolean = {
    val visited = mutable.HashSet.empty[RDD[_]]
    val stack = mutable.Stack[RDD[_]](rdd)
    var ok = true
    while (ok && stack.nonEmpty) {
      val r = stack.pop()
      if (visited.add(r)) {
        if (r.isBarrier()) ok = false
        r.dependencies.foreach {
          case _: ShuffleDependency[_, _, _] => ok = false
          case d: Dependency[_]              => stack.push(d.rdd)
        }
      }
    }
    ok
  }

  def runJob[T, U](
      sc: SparkContext,
      rdd: RDD[T],
      func: (TaskContext, Iterator[T]) => U,
      partitions: Seq[Int],
      resultHandler: (Int, U) => Unit): Unit = {
    val env = SparkEnv.get
    val dag = sc.dagScheduler
    val jobId = dag.nextJobId.getAndIncrement()
    val stageId = InlineStageIds.next(dag)
    val properties = Utils.cloneProperties(sc.getLocalProperties)
    val description = Option(properties.getProperty(SparkContext.SPARK_JOB_DESCRIPTION))
      .getOrElse(rdd.toString)
    val start = System.nanoTime()
    var failed = true
    env.outputCommitCoordinator.stageStart(stageId, rdd.partitions.length - 1)
    try {
      checkCancelledBeforeStart(properties, stageId)
      partitions.zipWithIndex.foreach { case (p, index) =>
        val value =
          try runTask(env, rdd, func, p, jobId, stageId, rdd.partitions.length, properties)
          catch { case NonFatal(e) => throw jobFailure(e, stageId) }
        resultHandler(index, value)
      }
      failed = false
    } finally {
      env.outputCommitCoordinator.stageEnd(stageId)
      sc.listenerBus.post(InlineJob(jobId, stageId, partitions.size, System.nanoTime() - start, description, failed, properties))
    }
    rdd.doCheckpoint()
  }

  private def checkCancelledBeforeStart(properties: Properties, stageId: Int): Unit = {
    val group = properties.getProperty(SparkContext.SPARK_JOB_GROUP_ID)
    if (group != null && cancelledGroups.contains(group)) {
      throw new SparkException(s"Job aborted due to stage failure: stage $stageId.0 (inline) cancelled as part of job group $group")
    }
    val tags = properties.getProperty(SparkContext.SPARK_JOB_TAGS)
    if (tags != null && tags.split(SparkContext.SPARK_JOB_TAGS_SEP).exists(cancelledTags.contains)) {
      throw new SparkException(s"Job aborted due to stage failure: stage $stageId.0 (inline) cancelled by job tag")
    }
  }

  private def runTask[T, U](
      env: SparkEnv,
      rdd: RDD[T],
      func: (TaskContext, Iterator[T]) => U,
      partition: Int,
      jobId: Int,
      stageId: Int,
      numPartitions: Int,
      properties: Properties): U = {
    val taskId = nextTaskId.getAndIncrement()
    val blockManager = env.blockManager
    val memoryManager = new TaskMemoryManager(env.memoryManager, taskId)
    val context = new TaskContextImpl(
      stageId, 0, partition, taskId, 0, numPartitions, memoryManager, properties,
      env.metricsSystem, TaskMetrics.empty, 1, Map.empty)
    val previous = TaskContext.get()
    val prevFilePath = if (previous != null) InputFileBlockHolder.getInputFilePath.toString else null
    val prevOffset   = if (previous != null) InputFileBlockHolder.getStartOffset else -1L
    val prevLength   = if (previous != null) InputFileBlockHolder.getLength else -1L
    var registered = false
    try {
      blockManager.registerTask(taskId)
      registered = true
      running.put(taskId, RunningTask(context, properties, jobId, stageId))
      InputFileBlockHolder.initialize()
      TaskContext.setTaskContext(context)
      try {
        context.killTaskIfInterrupted()
        val r = func(context, rdd.iterator(rdd.partitions(partition), context))
        context.markTaskCompleted(None)
        r
      } catch {
        case t: Throwable =>
          try context.markTaskFailed(t)
          catch { case NonFatal(e) => t.addSuppressed(e) }
          try context.markTaskCompleted(Some(t))
          catch { case NonFatal(e) => t.addSuppressed(e) }
          throw t
      }
    } finally {
      running.remove(taskId)
      try {
        if (registered) {
          blockManager.memoryStore.releaseUnrollMemoryForThisTask(MemoryMode.ON_HEAP)
          blockManager.memoryStore.releaseUnrollMemoryForThisTask(MemoryMode.OFF_HEAP)
          memoryManager.cleanUpAllAllocatedMemory()
          blockManager.releaseAllLocksForTask(taskId)
        }
      } finally {
        if (previous == null) {
          TaskContext.unset()
          InputFileBlockHolder.unset()
        } else {
          TaskContext.setTaskContext(previous)
          InputFileBlockHolder.set(prevFilePath, prevOffset, prevLength)
        }
      }
    }
  }

  /** The exception the DAGScheduler would have thrown for this task failure (see `abortStage`). */
  private def jobFailure(e: Throwable, stageId: Int): Throwable = e match {
    case st: Exception with SparkThrowable
        if st.getCondition != null && !SparkThrowableHelper.isInternalError(st.getCondition) => st
    case _ =>
      new SparkException(
        s"Job aborted due to stage failure: Task failed in stage $stageId.0 (inline), most recent failure: $e", e)
  }

  /** Marks the running inline tasks matching `matches` as interrupted. */
  private def cancel(reason: String)(matches: RunningTask => Boolean): Unit =
    running.values().asScala.foreach { rt =>
      if (matches(rt)) rt.context.markInterrupted(reason)
    }

  def cancelJob(jobId: Int, reason: String): Unit =
    cancel(reason)(_.jobId == jobId)

  def cancelStage(stageId: Int, reason: String): Unit =
    cancel(reason)(_.stageId == stageId)

  def cancelJobGroup(groupId: String, reason: String): Unit =
    cancel(reason)(_.properties.getProperty(SparkContext.SPARK_JOB_GROUP_ID) == groupId)

  def cancelJobGroupAndFutureJobs(groupId: String, reason: String): Unit = {
    if (groupId != null) cancelledGroups.add(groupId)
    cancelJobGroup(groupId, reason)
  }

  def cancelJobsWithTag(tag: String, reason: String): Unit =
    cancel(reason)(rt => Option(rt.properties.getProperty(SparkContext.SPARK_JOB_TAGS))
      .exists(_.split(SparkContext.SPARK_JOB_TAGS_SEP).contains(tag)))

  def cancelJobsWithTagWithFuture(tag: String, reason: String): Unit = {
    if (tag != null) cancelledTags.add(tag)
    cancelJobsWithTag(tag, reason)
  }

  def cancelAll(reason: String): Unit = cancel(reason)(_ => true)
}

/** Stage ids for inline jobs, from the DAGScheduler's own counter so ids never collide. */
private[scheduler] object InlineStageIds {
  private lazy val field = {
    val f = classOf[DAGScheduler].getDeclaredFields.find(_.getName.endsWith("nextStageId"))
      .getOrElse(throw new IllegalStateException("sparky: DAGScheduler.nextStageId not found (Spark version?)"))
    f.setAccessible(true)
    f
  }
  def next(dag: DAGScheduler): Int =
    field.get(dag).asInstanceOf[java.util.concurrent.atomic.AtomicInteger].getAndIncrement()
}

/**
 * Base of `InlineSparkContext`, in Spark's package to reach `SparkContext.clean`: while jobs run
 * inline, closures are never serialized, so `clean` skips its serializability check. The check
 * serializes every RDD closure when the RDD is built (with the plan it references); inline tasks
 * leave per-task state in driver-side operators (e.g. `SortExec.rowSorter`, which executor tasks
 * only set on deserialized copies), so the check would fail on plans that already ran.
 */
abstract class InlineSparkContextBase(config: org.apache.spark.SparkConf) extends SparkContext(config) {

  /** Whether jobs started from the current thread run inline. */
  protected def inlineEnabled: Boolean

  override private[spark] def clean[F <: AnyRef](f: F, checkSerializable: Boolean = true): F =
    super.clean(f, checkSerializable && !inlineEnabled)

  override private[spark] def cancelJobsWithTagWithFuture(tag: String, reason: String): scala.concurrent.Future[Seq[ActiveJob]] = {
    InlineJobRunner.cancelJobsWithTagWithFuture(tag, reason)
    super.cancelJobsWithTagWithFuture(tag, reason)
  }
}
