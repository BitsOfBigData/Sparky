package com.bitsofbigdata.sparky

import org.apache.spark.sql.internal.SQLConf

/**
 * Sparky's configuration keys. Profiles set them; every rule Sparky installs is inert until its
 * key is on, so the extensions can be loaded (ServiceLoader) into any session without effect.
 */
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

  def singleStageEnabled(conf: SQLConf): Boolean =
    conf.getConfString(SingleStageEnabled, "false").toBoolean

  def typedArrayFixEnabled(conf: SQLConf): Boolean =
    conf.getConfString(TypedArrayFixEnabled, "false").toBoolean

  def strict(conf: SQLConf): Boolean =
    conf.getConfString(Strict, "false").toBoolean
}
