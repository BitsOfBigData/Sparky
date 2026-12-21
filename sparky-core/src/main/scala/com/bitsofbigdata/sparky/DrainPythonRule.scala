package com.bitsofbigdata.sparky

import java.lang.reflect.Field
import java.util.concurrent.ConcurrentHashMap

import scala.util.control.NonFatal

import org.apache.spark.TaskContext
import org.apache.spark.rdd.RDD
import org.apache.spark.sparky.SparkInternals
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, SortOrder}
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{BaseLimitExec, CollectLimitExec, SparkPlan, UnaryExecNode}
import org.apache.spark.sql.execution.python.EvalPythonExec

/**
 * Keeps PySpark's worker pool warm across tests, streaming queries, and early-exit actions:
 *
 *  1. **Shared worker pool across cloned sessions / streaming queries:** every Structured Streaming
 *     query (and `spark.newSession()`) clones `SparkSession` with a fresh `jobArtifactUUID`, even
 *     when no per-session artifacts (`addFile`/`addArchive`/`addJar`) were added. Because
 *     `BasePythonRunner` puts `SPARK_JOB_ARTIFACT_UUID` into `envVars` and `SparkEnv` keys its
 *     `pythonWorkers` map by `(exec, module, envVars)`, every streaming query spawns and leaks a
 *     brand new `pyspark.daemon` + worker (~800–1,000 ms each). When the active `SparkContext` has
 *     no custom artifacts for that UUID, resetting `jobArtifactUUID` to `None` lets every query
 *     reuse the single warm default worker pool.
 *
 *  2. **Drain on Limit / `isEmpty()`:** prevents early-exit operators (`isEmpty()`, `first()`,
 *     `head()`, `take()`, `limit()`) above `EvalPythonExec` from closing the task before the
 *     Python worker reaches `END_OF_STREAM` (which otherwise kills the worker with
 *     `BrokenPipeError`, costing ~250–600 ms on the next UDF call).
 *
 * Active whenever [[SparkyConf.SingleStageEnabled]] is on (`planRewrites` and `patchedEngine`).
 */
@com.bitsofbigdata.sparky.InternalApi
object DrainPythonRule extends Rule[SparkPlan] {

  private val DefaultMaxDrainRows = 10000
  private val uuidFieldCache = new ConcurrentHashMap[Class[_], Option[Field]]()

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!SparkyConf.singleStageEnabled(conf)) return plan
    SparkInternals.activeContext.foreach { sc =>
      plan.foreach { node =>
        if (node.getClass.getName.startsWith("org.apache.spark.sql.execution.python.")) {
          normalizeArtifactUuid(node, sc)
        }
      }
    }
    if (!hasLimit(plan)) return plan
    wrap(plan)
  }

  private def hasLimit(plan: SparkPlan): Boolean =
    plan.exists {
      case _: CollectLimitExec | _: BaseLimitExec => true
      case _                                      => false
    }

  private def wrap(plan: SparkPlan): SparkPlan = plan match {
    case d: DrainPythonExec => d.withNewChildren(Seq(d.child.mapChildren(wrap)))
    case p: EvalPythonExec  => DrainPythonExec(p.mapChildren(wrap), DefaultMaxDrainRows)
    case other              => other.mapChildren(wrap)
  }

  private def normalizeArtifactUuid(node: SparkPlan, sc: org.apache.spark.SparkContext): Unit = {
    findUuidField(node.getClass).foreach { field =>
      try {
        field.get(node) match {
          case Some(uuid: String) if uuid != "default" && !SparkInternals.hasSessionArtifacts(sc, uuid) =>
            field.set(node, None)
          case _ => ()
        }
      } catch {
        case NonFatal(_) => ()
      }
    }
  }

  private def findUuidField(cls: Class[_]): Option[Field] =
    uuidFieldCache.computeIfAbsent(cls, c => {
      var cur: Class[_] = c
      var found: Option[Field] = None
      while (cur != null && found.isEmpty) {
        val f = cur.getDeclaredFields.find { fld =>
          val n = fld.getName
          (n == "jobArtifactUUID" || n.endsWith("$$jobArtifactUUID")) &&
            classOf[Option[_]].isAssignableFrom(fld.getType)
        }
        f.foreach { fld =>
          fld.setAccessible(true)
          found = Some(fld)
        }
        cur = cur.getSuperclass
      }
      found
    })
}

@com.bitsofbigdata.sparky.InternalApi
final case class DrainPythonExec(child: SparkPlan, maxDrainRows: Int) extends UnaryExecNode {
  override def output: Seq[Attribute] = child.output
  override def outputPartitioning: Partitioning = child.outputPartitioning
  override def outputOrdering: Seq[SortOrder] = child.outputOrdering

  override protected def doExecute(): RDD[InternalRow] = {
    val cap = maxDrainRows
    child.execute().mapPartitions { iter =>
      val tc = TaskContext.get()
      if (tc != null) {
        var taskFailed = false
        tc.addTaskFailureListener((_, _) => taskFailed = true)
        tc.addTaskCompletionListener[Unit] { ctx =>
          if (!taskFailed && !ctx.isInterrupted()) {
            try {
              var drained = 0
              while (drained < cap && iter.hasNext) {
                iter.next()
                drained += 1
              }
            } catch {
              case NonFatal(_) => ()
            }
          }
        }
      }
      iter
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): DrainPythonExec =
    copy(child = newChild)
}
