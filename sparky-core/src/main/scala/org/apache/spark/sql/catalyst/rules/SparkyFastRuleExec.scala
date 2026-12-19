package org.apache.spark.sql.catalyst.rules

import java.util.Locale

import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.internal.SQLConf
import org.slf4j.LoggerFactory

/**
 * Fast `RuleExecutor` loop without `RuleExecutor.getCurrentMetrics()` / `QueryExecutionMetering`
 * / per-rule `System.nanoTime()` overhead when plan-change validation and plan-change logging are off.
 */
private[sql] object SparkyFastRuleExec {

  private val planChangeLogger = LoggerFactory.getLogger(classOf[PlanChangeLogger[_]])

  private def isPlanChangeLoggingActive(sqlConf: SQLConf): Boolean = {
    val level = sqlConf.getConfString("spark.sql.planChangeLog.level", "TRACE").trim.toUpperCase(Locale.ROOT)
    level != "TRACE" || planChangeLogger.isTraceEnabled
  }

  def canRun(sqlConf: SQLConf): Boolean =
    !sqlConf.getConf(SQLConf.PLAN_CHANGE_VALIDATION) &&
      !org.apache.spark.sql.sparky.SparkSessionCompat.lightweightPlanChangeValidation(sqlConf) &&
      !isPlanChangeLoggingActive(sqlConf)

  def execute(
      batches: Seq[RuleExecutor[LogicalPlan]#Batch],
      execName: String,
      plan: LogicalPlan,
      sqlConf: SQLConf): LogicalPlan = {
    if (!canRun(sqlConf)) {
      return null
    }
    var curPlan = plan
    val batchIter = batches.iterator
    while (batchIter.hasNext) {
      val batch = batchIter.next()
      val maxIters = batch.strategy.maxIterations
      var iteration = 1
      var lastPlan = curPlan
      var continue = true
      while (continue) {
        val ruleIter = batch.rules.iterator
        while (ruleIter.hasNext) {
          val rule = ruleIter.next()
          curPlan = rule(curPlan)
        }
        iteration += 1
        if (iteration > maxIters) {
          if (iteration != 2 && batch.strategy.errorOnExceed) {
            val ending =
              if (batch.strategy.maxIterationsSetting == null) "."
              else s", please set '${batch.strategy.maxIterationsSetting}' to a larger value."
            throw new RuntimeException(
              s"Max iterations (${iteration - 1}) reached for batch ${batch.name} in $execName$ending")
          }
          continue = false
        } else if (curPlan.fastEquals(lastPlan)) {
          continue = false
        }
        lastPlan = curPlan
      }
    }
    curPlan
  }
}
