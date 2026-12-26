package org.apache.spark.scheduler

import java.io.{ByteArrayOutputStream, NotSerializableException, ObjectOutputStream}
import java.nio.ByteBuffer
import java.util.Properties
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

import scala.collection.mutable
import com.bitsofbigdata.sparky.internal.JavaCompat._
import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.spark.{Dependency, ShuffleDependency, SparkContext, SparkEnv, SparkException, SparkThrowable, SparkThrowableHelper, TaskContext, TaskContextImpl}
import org.apache.spark.executor.TaskMetrics
import org.apache.spark.memory.{MemoryMode, TaskMemoryManager}
import org.apache.spark.rdd.{InputFileBlockHolder, RDD}
import org.apache.spark.serializer.SerializationDebugger
import org.apache.spark.sql.execution.UnsafeExternalRowSorter
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.{AccumulatorContext, AccumulatorV2, SerializableConfiguration, Utils}

/** Posted on the listener bus for every job Sparky ran inline (no SparkListenerJobStart/End for them). */
@com.bitsofbigdata.sparky.InternalApi
case class InlineJob(jobId: Int, stageId: Int, numTasks: Int, durationNs: Long, description: String,
    failed: Boolean, properties: java.util.Properties = null) extends SparkListenerEvent

/**
 * Runs a result job on the calling thread, one partition after the other, instead of submitting it
 * to the DAGScheduler: no job/stage/task-set bookkeeping, closures copied only on request, no task
 * scheduling, no result serialization. What a task needs from its environment is set up as the
 * executor does it (`Task.run`): a `TaskContextImpl` with the job's local properties, a task memory
 * manager, block-manager task registration, the output commit coordinator's stage state,
 * `InputFileBlockHolder`; and torn down the same way.
 *
 * Only jobs without shuffle dependencies in their lineage qualify (a shuffle needs map stages,
 * which only the DAGScheduler runs) and no barrier RDDs.
 */
@com.bitsofbigdata.sparky.InternalApi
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
      resultHandler: (Int, U) => Unit,
      copyClosures: Boolean = false,
      copyConfInMemory: Boolean = true): Unit = {
    val env = SparkEnv.get
    // Once per job, before anything runs; deserialized once per task, as the DAGScheduler does it.
    val task = if (copyClosures) serialize(rdd, func, copyConfInMemory) else null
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
          try runTask(env, rdd, func, task, p, jobId, stageId, rdd.partitions.length, properties)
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

  /**
   * As `closureSerializer` does it, but aware of what inline tasks without copies leave in the driver's
   * objects: sorters in `SortExec` (not serializable, every task creates its own) and the `SQLConf` of
   * `SQLExecutionRDD` (serialized without its settings). With `confInMemory`, Hadoop configurations are
   * copied now and once more per task: their serialized form compresses each of about 1,000 entries.
   */
  private def serialize(rdd: RDD[_], func: AnyRef, confInMemory: Boolean): SerializedTask = {
    val task = (rdd, func)
    val confs = mutable.ArrayBuffer.empty[Configuration]
    val bytes = new ByteArrayOutputStream()
    val out = new ObjectOutputStream(bytes) {
      enableReplaceObject(true)
      override def replaceObject(o: AnyRef): AnyRef = o match {
        case _: UnsafeExternalRowSorter => null
        case conf: SQLConf              => new ConfCopy(conf.getAllConfs.toArray)
        case c: SerializableConfiguration if confInMemory && c.value != null =>
          confs += new Configuration(c.value)
          new HadoopConfRef(confs.size - 1)
        case _                          => o
      }
    }
    try { out.writeObject(task); out.close() }
    catch { case e: NotSerializableException =>
      throw new SparkException("Task not serializable", SerializationDebugger.improveException(task, e)) }
    new SerializedTask(ByteBuffer.wrap(bytes.toByteArray), confs.toArray)
  }

  /** A task's bytes and the Hadoop configurations they refer to by position. */
  private final class SerializedTask(bytes: ByteBuffer, confs: Array[Configuration]) {
    def copy[T](env: SparkEnv): T = {
      val outer = currentConfs.get()
      currentConfs.set(confs)
      try env.closureSerializer.newInstance().deserialize[Any](bytes.duplicate(), Utils.getContextOrSparkClassLoader).asInstanceOf[T]
      finally currentConfs.set(outer)
    }
  }

  private val currentConfs = new ThreadLocal[Array[Configuration]]

  private final class HadoopConfRef(index: Int) extends Serializable {
    private def readResolve(): AnyRef = new SerializableConfiguration(new Configuration(InlineJobRunner.currentConfs.get()(index)))
  }

  private final class ConfCopy(settings: Array[(String, String)]) extends Serializable {
    private def readResolve(): AnyRef = {
      val conf = new SQLConf()
      settings.foreach { case (k, v) => conf.setConfString(k, v) }
      conf
    }
  }

  /** Adds the task's accumulator values to the driver's, like `DAGScheduler.updateAccumulators`. */
  private def mergeAccumulators(context: TaskContextImpl, failed: Boolean): Unit =
    context.taskMetrics._externalAccums.foreach { acc =>
      if (!acc.isZero && (!failed || acc.countFailedValues)) {
        AccumulatorContext.get(acc.id).foreach(_.asInstanceOf[AccumulatorV2[Any, Any]].merge(acc.asInstanceOf[AccumulatorV2[Any, Any]]))
      }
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
      task: SerializedTask,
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
        val split = rdd.partitions(partition)
        if (task == null) {
          val r = func(context, rdd.iterator(split, context))
          context.markTaskCompleted(None)
          r
        } else {
          // Accumulators register themselves with the TaskContext when they are deserialized.
          val (taskRdd, taskFunc) = task.copy[(RDD[T], (TaskContext, Iterator[T]) => U)](env)
          val r = taskFunc(context, taskRdd.iterator(split, context))
          context.markTaskCompleted(None)
          mergeAccumulators(context, failed = false)
          r
        }
      } catch {
        case t: Throwable =>
          try context.markTaskFailed(t)
          catch { case NonFatal(e) => t.addSuppressed(e) }
          try context.markTaskCompleted(Some(t))
          catch { case NonFatal(e) => t.addSuppressed(e) }
          if (task != null) mergeAccumulators(context, failed = true)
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
        if {
          val cond = org.apache.spark.sql.sparky.SparkSessionCompat.errorCondition(st)
          cond != null && !SparkThrowableHelper.isInternalError(cond)
        } => st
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
