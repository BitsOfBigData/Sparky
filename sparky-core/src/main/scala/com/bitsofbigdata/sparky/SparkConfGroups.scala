package com.bitsofbigdata.sparky

import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}

/**
 * A named set of Spark settings. `static` groups must be applied before the SparkContext /
 * session is created; the others can also be set at runtime via `spark.conf.set`.
 */
final case class ConfGroup(name: String, settings: Map[String, String], static: Boolean = false)

/**
 * Semantics-neutral Spark settings that cut fixed per-query overhead for tiny test datasets.
 *
 * Every group can be applied on its own, which the benchmark uses for ablation. None of these
 * settings changes query results; they change how much machinery runs around the operators.
 */
object SparkConfGroups {

  /** Things that only matter while the SparkContext boots. */
  val boot: ConfGroup = ConfGroup(
    "boot",
    Map(
      "spark.ui.enabled"                           -> "false",
      "spark.ui.showConsoleProgress"               -> "false",
      "spark.metrics.staticSources.enabled"        -> "false",
      "spark.metrics.executorMetricsSource.enabled" -> "false",
      "spark.sql.catalogImplementation"            -> "in-memory",
      "spark.driver.host"                          -> "localhost",
      "spark.driver.bindAddress"                   -> "127.0.0.1"
    ),
    static = true
  )

  /**
   * One task slot, no AQE, and every shuffle sized to exactly one partition. That last part is
   * what lets [[SingleStageRule]] turn shuffles into narrow coalesces. Parallel file listing
   * (Spark's file index for many paths, Delta's VACUUM) defaults to 10,000-way jobs; one task
   * lists a test table's few files faster (VACUUM: 7.7 s -> 0.8 s).
   */
  val execution: ConfGroup = ConfGroup(
    "execution",
    Map(
      "spark.master"                         -> "local[1]",
      "spark.default.parallelism"            -> "1",
      "spark.sql.adaptive.enabled"           -> "false",
      "spark.sql.shuffle.partitions"         -> "1",
      "spark.sql.leafNodeDefaultParallelism" -> "1",
      "spark.sql.sources.parallelPartitionDiscovery.parallelism" -> "1"
    )
  )

  /** Optimizer/planner work that never pays off on single-partition, tiny inputs. */
  val planning: ConfGroup = ConfGroup(
    "planning",
    Map(
      "spark.sql.planChangeValidation"                       -> "false",
      "spark.sql.lightweightPlanChangeValidation"            -> "false",
      "spark.sql.optimizer.dynamicPartitionPruning.enabled"  -> "false",
      "spark.sql.optimizer.runtime.bloomFilter.enabled"      -> "false",
      "spark.sql.autoBroadcastJoinThreshold"                 -> "-1"
    )
  )

  /**
   * Interpreted expression evaluation instead of Janino compilation. Compilation dominates for
   * many distinct, tiny queries; some code paths still compile, hence the larger cache.
   */
  val codegen: ConfGroup = ConfGroup(
    "codegen",
    Map(
      "spark.sql.codegen.wholeStage"       -> "false",
      "spark.sql.codegen.factoryMode"      -> "NO_CODEGEN",
      "spark.sql.codegen.cache.maxEntries" -> "2000",
      // interpreted deserializers need TypedArrayFix to decode Array[String] fields (Spark 4.2 bug)
      SparkyConf.TypedArrayFixEnabled      -> "true"
    ),
    static = true // cache.maxEntries is a static conf; the rest are runtime-settable
  )

  /** Integrity checks of shuffle files (on by default since 4.1/4.2); only matter for shuffles that remain. */
  val shuffle: ConfGroup = ConfGroup(
    "shuffle",
    Map(
      "spark.sql.shuffle.orderIndependentChecksum.enabled"                -> "false",
      "spark.sql.shuffle.orderIndependentChecksum.enableFullRetryOnMismatch" -> "false",
      "spark.shuffle.checksum.enabled"                                    -> "false",
      "spark.shuffle.compress"                                            -> "false"
    ),
    static = true
  )

  /**
   * Every SQL execution renders its plan for the UI/listener event, even with the UI off; the
   * default `formatted` mode does extra passes (operator ids, subquery sections). Display only.
   */
  val events: ConfGroup = ConfGroup(
    "events",
    Map("spark.sql.ui.explainMode" -> "simple")
  )

  /**
   * Local file system without forked processes (see [[fs.FastLocalFileSystem]]): Hadoop shells out
   * to `chmod` / `readlink` for every created file and every FileContext rename (streaming
   * checkpoints, Delta commits) when libhadoop is not installed. Same permissions, same link
   * status, Hadoop's own rename.
   */
  val localFs: ConfGroup = ConfGroup(
    "local-fs",
    Map(
      "spark.hadoop.fs.file.impl"                  -> classOf[fs.FastLocalFileSystem].getName,
      "spark.hadoop.fs.AbstractFileSystem.file.impl" -> classOf[fs.FastLocalFs].getName
    ),
    static = true
  )

  /** Profile `singleNodeConfig`: settings only (plus [[TypedArrayFix]] and the local file system). */
  val singleNode: Seq[ConfGroup] = Seq(boot, execution, planning, codegen, shuffle, events, localFs)

  /** Profile `planRewrites` adds this: [[SingleStageRule]] collapses single-partition shuffles. */
  val singleStage: ConfGroup = ConfGroup("single-stage", Map(SparkyConf.SingleStageEnabled -> "true"))

  /**
   * Profile `patchedEngine` adds this: shuffle-free jobs run inline on the calling thread. Needs an
   * [[InlineSparkContext]], which only `SparkySession.builder()` creates.
   */
  val inline: ConfGroup = ConfGroup("inline", Map(SparkyConf.InlineEnabled -> "true"))

  /**
   * Profile `patchedEngine` adds this: metrics-free `RuleExecutor` loop in Analyzer and Optimizer
   * when plan-change validation is off.
   */
  val fastRuleExec: ConfGroup = ConfGroup("fast-rule-exec", Map(SparkyConf.FastRuleExecEnabled -> "true"))

  /** Every group a profile can contain (for lookups by name). */
  lazy val known: Seq[ConfGroup] = singleNode ++ Seq(singleStage, inline, fastRuleExec, singlePassAnalyzer)

  /**
   * Opt-in, NOT part of any profile: Spark 4.2's single-pass analyzer, used only for plans it fully
   * supports (falls back to the fixed-point analyzer otherwise). Marked "under development" by
   * Spark, so it is measured but not enabled by default.
   */
  val singlePassAnalyzer: ConfGroup = ConfGroup(
    "single-pass-analyzer",
    Map("spark.sql.analyzer.singlePassResolver.enabledTentatively" -> "true")
  )

  def byName(name: String): ConfGroup =
    known.find(_.name == name).getOrElse(
      throw new IllegalArgumentException(s"unknown group '$name' (known: ${known.map(_.name).mkString(", ")})"))

  /** Merges groups; later groups win, except `spark.sql.extensions`, whose values are concatenated. */
  def settings(groups: Seq[ConfGroup]): Map[String, String] =
    groups.foldLeft(Map.empty[String, String])((acc, g) => merge(acc, g.settings))

  val SqlExtensions = "spark.sql.extensions"

  /** `base ++ extra`, concatenating (without duplicates) the `spark.sql.extensions` lists. */
  def merge(base: Map[String, String], extra: Map[String, String]): Map[String, String] = {
    val merged = base ++ extra
    (base.get(SqlExtensions), extra.get(SqlExtensions)) match {
      case (Some(a), Some(b)) =>
        val classes = (a.split(',') ++ b.split(',')).map(_.trim).filter(_.nonEmpty).distinct
        merged + (SqlExtensions -> classes.mkString(","))
      case _ => merged
    }
  }

  /**
   * The part of the profile a running session can switch with `spark.conf.set`: SQL settings
   * that are not static. Used to compare stock and Sparky settings inside one JVM.
   */
  def sessionSettings(groups: Seq[ConfGroup]): Map[String, String] = {
    val _ = StaticSQLConf.CATALOG_IMPLEMENTATION // static keys register when StaticSQLConf initializes
    settings(groups).filter { case (k, _) => k.startsWith("spark.sql.") && !SQLConf.isStaticConfigKey(k) }
  }

  /**
   * The profile as `-Dspark.*` JVM options. `SparkConf` loads `spark.*` system properties, so a
   * consumer can switch production `SparkSession.builder.getOrCreate()` code to the profile from
   * its test JVM options alone.
   */
  def javaOptions(settings: Map[String, String]): Seq[String] =
    settings.toSeq.sortBy(_._1).map { case (k, v) => s"-D$k=$v" }
}
