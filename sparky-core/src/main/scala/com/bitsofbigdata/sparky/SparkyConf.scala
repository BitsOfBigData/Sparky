package com.bitsofbigdata.sparky

import org.apache.spark.sql.internal.SQLConf

/**
 * Sparky's configuration keys. Profiles set them; every rule Sparky installs is inert until its
 * key is on, so the extensions can be loaded (ServiceLoader) into any session without effect.
 */
@com.bitsofbigdata.sparky.Experimental
object SparkyConf {
  /** Name of the active profile (`singleNodeConfig`, `planRewrites`, `patchedEngine`). Informational. */
  val Profile            = "spark.sparky.profile"
  /** Comma-separated [[SparkyComponents]] of the active profile. Informational. */
  val Components         = "spark.sparky.components"

  /** [[SingleStageRule]] (profile `planRewrites` and above); default `false`. */
  val SingleStageEnabled = "spark.sparky.singleStage.enabled"
  /** [[TypedArrayFix]] (every profile, with the `codegen` group); default `false`. */
  val TypedArrayFixEnabled = "spark.sparky.typedArrayFix.enabled"
  /** Fail instead of falling back (plan kept unchanged, job sent to the DAGScheduler); default `false`. */
  val Strict             = "spark.sparky.strict"
  /**
   * Run shuffle-free jobs inline on the calling thread (needs an [[InlineSparkContext]]). Read per job
   * from the job's local properties (SQL executions copy session settings there), falling back to
   * the SparkConf; default `true` on an [[InlineSparkContext]].
   */
  val InlineEnabled      = "spark.sparky.inline.enabled"
  /** Convert small PySpark `createDataFrame` local inputs into JVM `LocalRelation`s; default `false` on stock/`singleNodeConfig`, `true` on `planRewrites`/`patchedEngine`. */
  val PythonLocalRelationEnabled  = "spark.sparky.python.localRelation.enabled"
  /** Maximum row count for PySpark `createDataFrame` → `LocalRelation` fast-path; default `10000`. */
  val PythonLocalRelationMaxRows  = "spark.sparky.python.localRelation.maxRows"
  /** Maximum pickled byte size for PySpark `createDataFrame` → `LocalRelation` fast-path; default `4194304` (4 MiB). */
  val PythonLocalRelationMaxBytes = "spark.sparky.python.localRelation.maxBytes"
  /** Metrics-free `RuleExecutor` loop for Analyzer and Optimizer (`planRewrites` and above), also in `newSession()`; default `false`. */
  val FastRuleExecEnabled         = "spark.sparky.fastRuleExec.enabled"

  def singleStageEnabled(conf: SQLConf): Boolean =
    conf.getConfString(SingleStageEnabled, "false").toBoolean

  def typedArrayFixEnabled(conf: SQLConf): Boolean =
    conf.getConfString(TypedArrayFixEnabled, "false").toBoolean

  def strict(conf: SQLConf): Boolean =
    conf.getConfString(Strict, "false").toBoolean

  def fastRuleExecEnabled(conf: SQLConf): Boolean =
    conf.getConfString(FastRuleExecEnabled, "false").equalsIgnoreCase("true")
}
