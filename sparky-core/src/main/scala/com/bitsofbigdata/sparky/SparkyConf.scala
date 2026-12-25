package com.bitsofbigdata.sparky

import org.apache.spark.sql.internal.SQLConf

/**
 * Sparky's configuration keys as its rules read them; users find theirs in [[SparkyOptions]]. Profiles set them; every rule Sparky installs is inert until its
 * key is on, so the extensions can be loaded (ServiceLoader) into any session without effect.
 */
@com.bitsofbigdata.sparky.InternalApi
object SparkyConf {
  /** Name of the active profile (`singleNodeConfig`, `planRewrites`, `patchedEngine`). Informational. */
  val Profile            = "spark.sparky.profile"
  /** Comma-separated [[SparkyComponents]] of the active profile. Informational. */
  val Components         = "spark.sparky.components"

  /** [[SingleStageRule]] (profile `planRewrites` and above); default `false`. */
  val SingleStageEnabled = SparkyOptions.SINGLE_STAGE_ENABLED
  /** [[TypedArrayFix]] (every profile, with the `codegen` group); default `false`. */
  val TypedArrayFixEnabled = SparkyOptions.TYPED_ARRAY_FIX_ENABLED
  /** Fail instead of falling back (plan kept unchanged, job sent to the DAGScheduler); default `false`. */
  val Strict             = SparkyOptions.STRICT
  /**
   * Run shuffle-free jobs inline on the calling thread (needs an [[InlineSparkContext]]). Read per job
   * from the job's local properties (SQL executions copy session settings there), falling back to
   * the SparkConf; default `true` on an [[InlineSparkContext]].
   */
  val InlineEnabled      = SparkyOptions.INLINE_ENABLED
  /**
   * Inline jobs that contain user functions run a serialized and deserialized copy of the RDD lineage and
   * the closures, as Spark's tasks do; default `true`. Read like [[InlineEnabled]].
   */
  val InlineCopyClosures = SparkyOptions.INLINE_COPY_CLOSURES
  /** Convert small PySpark `createDataFrame` local inputs into JVM `LocalRelation`s; default `false` on stock/`singleNodeConfig`, `true` on `planRewrites`/`patchedEngine`. */
  val PythonLocalRelationEnabled  = SparkyOptions.PYTHON_LOCAL_RELATION_ENABLED
  /** Maximum row count for PySpark `createDataFrame` → `LocalRelation` fast-path; default `10000`. */
  val PythonLocalRelationMaxRows  = SparkyOptions.PYTHON_LOCAL_RELATION_MAX_ROWS
  /** Maximum pickled byte size for PySpark `createDataFrame` → `LocalRelation` fast-path; default `4194304` (4 MiB). */
  val PythonLocalRelationMaxBytes = SparkyOptions.PYTHON_LOCAL_RELATION_MAX_BYTES
  /** Metrics-free `RuleExecutor` loop for Analyzer and Optimizer (`planRewrites` and above), also in `newSession()`; default `false`. */
  val FastRuleExecEnabled         = SparkyOptions.FAST_RULE_EXEC_ENABLED

  def singleStageEnabled(conf: SQLConf): Boolean =
    conf.getConfString(SingleStageEnabled, "false").toBoolean

  def typedArrayFixEnabled(conf: SQLConf): Boolean =
    conf.getConfString(TypedArrayFixEnabled, "false").toBoolean

  def strict(conf: SQLConf): Boolean =
    conf.getConfString(Strict, "false").toBoolean

  def fastRuleExecEnabled(conf: SQLConf): Boolean =
    conf.getConfString(FastRuleExecEnabled, "false").equalsIgnoreCase("true")
}
