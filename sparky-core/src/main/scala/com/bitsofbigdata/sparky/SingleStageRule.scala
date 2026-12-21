package com.bitsofbigdata.sparky

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicLong

import com.bitsofbigdata.sparky.internal.JavaCompat._

import org.apache.spark.sql.catalyst.plans.physical.SinglePartition
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{CoalesceExec, CollectLimitExec, CollectTailExec, SparkPlan, TakeOrderedAndProjectExec}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.exchange.{EnsureRequirements, ShuffleExchangeExec, ValidateRequirements}
import org.apache.spark.sql.internal.SQLConf

/**
 * Turns every single-partition shuffle into a narrow `CoalesceExec(1)`, so a query whose shuffles
 * all have one partition (see [[SparkConfGroups.execution]]) runs as ONE stage with ONE task, while
 * every operator above and below stays Spark's own implementation.
 *
 * Runs as `preColumnarTransitions`, i.e. after `EnsureRequirements` and before
 * `CollapseCodegenStages` / `ReuseExchangeAndSubquery`, for main queries, subqueries, cached plans
 * and every streaming micro-batch.
 *
 * Correctness: both a 1-partition shuffle and `CoalesceExec(1)` gather all rows into one partition;
 * `SinglePartition` satisfies every distribution the 1-partition hash/range/round-robin
 * partitioning satisfied, and a shuffle never provided an ordering, so `SortExec`s planned above it
 * stay valid. Shuffles with more than one partition are kept (`repartition(n)`, Delta checkpoints
 * that name part files after partition ids, state from an old streaming checkpoint).
 *
 * One case breaks that argument: an operator that relied on a partitioning PRESERVED through
 * several children, e.g. an aggregate over `Union(join, join)` (EXCEPT ALL / INTERSECT ALL) where
 * both joins are hash-partitioned on the same key with one partition. After the collapse the union
 * has one partition per child. Then `EnsureRequirements` runs again over the rewritten plan (adding
 * a 1-partition shuffle above the union) and that is collapsed too. If the result still fails
 * `ValidateRequirements`, the original plan is kept.
 */
@com.bitsofbigdata.sparky.InternalApi
object SingleStageRule extends Rule[SparkPlan] {

  override def apply(plan: SparkPlan): SparkPlan = {
    val conf = SQLConf.get
    if (!SparkyConf.singleStageEnabled(conf)) {
      plan
    } else if (conf.adaptiveExecutionEnabled || isAdaptive(plan)) {
      SparkySettingsCheck.misconfigured(conf, "spark.sql.adaptive.enabled=true (AQE plans are left alone)")
      plan
    } else {
      SparkySettingsCheck.check(conf, plan)
      val rewritten = collapse(plan)
      lazy val repaired = collapse(EnsureRequirements().apply(rewritten))
      if (rewritten eq plan) plan
      else if (ValidateRequirements.validate(rewritten) || !ValidateRequirements.validate(plan)) rewritten
      else if (ValidateRequirements.validate(repaired)) repaired
      else {
        // Safety net: never hand Spark a plan whose requirements the rewrite broke.
        SparkyGuard.record(s"SingleStageRule rewrite failed validation; kept the original plan:\n${plan.treeString}")
        if (SparkyConf.strict(conf)) {
          throw new IllegalStateException("sparky: SingleStageRule produced an invalid plan for\n" + plan.treeString)
        }
        plan
      }
    }
  }

  private def collapse(plan: SparkPlan): SparkPlan = {
    val keep = sharedNondeterministicShuffles(plan)
    plan.transformUp {
      case s: ShuffleExchangeExec if s.outputPartitioning.numPartitions == 1 && !keep(s.canonicalized) =>
        CoalesceExec(1, s.child)
      // These operators build a hidden shuffle in doExecute when their child has >1 partition.
      case l: CollectLimitExec if !singlePartition(l.child) =>
        l.withNewChildren(Seq(CoalesceExec(1, l.child)))
      case t: CollectTailExec if !singlePartition(t.child) =>
        t.withNewChildren(Seq(CoalesceExec(1, t.child)))
      case t: TakeOrderedAndProjectExec if !singlePartition(t.child) =>
        t.withNewChildren(Seq(CoalesceExec(1, t.child)))
    }
  }

  private def singlePartition(p: SparkPlan): Boolean = p.outputPartitioning == SinglePartition

  private def isAdaptive(plan: SparkPlan): Boolean =
    plan.exists {
      case _: AdaptiveSparkPlanExec | _: QueryStageExec => true
      case _ => false
    }

  /**
   * `ReplaceCTERefWithRepartition` inserts a shuffle under every reference of a non-deterministic
   * CTE so exchange reuse hands all references the same rows. Collapsing those would make each
   * reference recompute `rand()`/`uuid()` differently, so duplicated shuffles over
   * non-deterministic subtrees are kept.
   */
  private def sharedNondeterministicShuffles(plan: SparkPlan): SparkPlan => Boolean = {
    val shuffles = plan.collect { case s: ShuffleExchangeExec => s }
    if (shuffles.size < 2) _ => false
    else {
      val duplicated = shuffles.groupBy(_.canonicalized).collect {
        case (key, group) if group.size > 1 && group.head.child.exists(n => !n.expressions.forall(_.deterministic)) => key
      }.toSet
      duplicated.contains
    }
  }
}

/**
 * Effective-settings check: the extensions can be active (e.g. `spark.sparky.singleStage.enabled` set by hand) while the profile
 * is not, and then the rule silently has nothing to do. Warns once per JVM and records a guard
 * event; with `spark.sparky.strict=true` the query fails instead.
 */
@com.bitsofbigdata.sparky.InternalApi
object SparkySettingsCheck {
  private val log = org.slf4j.LoggerFactory.getLogger("com.bitsofbigdata.sparky")
  private val warned = new java.util.concurrent.atomic.AtomicBoolean(false)

  def misconfigured(conf: SQLConf, what: String): Unit = {
    val message = s"sparky: SingleStageRule is on but the profile's settings are not: $what. " +
      "Create the session with SparkySession.builder() without overriding single-partition settings; " +
      "otherwise queries run like stock Spark."
    if (SparkyConf.strict(conf)) throw new IllegalStateException(message)
    if (warned.compareAndSet(false, true)) {
      log.warn(message)
      SparkyGuard.record(message)
    }
  }

  /** Inspects settings the rule depends on; called for every plan the rule sees. */
  def check(conf: SQLConf, plan: SparkPlan): Unit = {
    val partitions = conf.numShufflePartitions
    if (partitions != 1 && plan.exists(_.isInstanceOf[ShuffleExchangeExec])) {
      misconfigured(conf, s"spark.sql.shuffle.partitions=$partitions (only 1-partition shuffles are collapsed)")
    }
  }
}

/** Records plans the rule refused to rewrite (inspectable from tests and the benchmark). */
@com.bitsofbigdata.sparky.InternalApi
object SparkyGuard {
  private val events = new ConcurrentLinkedQueue[String]()
  private val count  = new AtomicLong()

  def record(message: String): Unit = {
    count.incrementAndGet()
    if (events.size() < 100) events.add(message)
  }

  def eventCount: Long = count.get()
  def recentEvents: Seq[String] = events.asScala.toSeq
  def clear(): Unit = { events.clear(); count.set(0) }
}
