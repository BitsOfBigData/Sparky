package com.bitsofbigdata.sparky

import scala.annotation.varargs

/**
 * The profiles. Each level contains the previous one; components add their own tuning per level.
 *
 * {{{
 *   SparkySession.builder()
 *     .profile(SparkyProfiles.planRewrites(SparkyComponents.DELTA_LAKE))
 *     .getOrCreate()
 * }}}
 *
 *  - [[singleNodeConfig]]: Spark settings only, tuned for tiny data on one node (CI). Stock semantics.
 *  - [[planRewrites]]: + plan rewrite rules ([[SingleStageRule]]): one stage, one task per query.
 *    Same results as stock Spark (checked by the conformance corpus).
 *  - [[patchedEngine]]: + replaced Spark internals (inline jobs without the DAGScheduler; with
 *    Delta: driver-side table state, in-memory MERGE/UPDATE/DELETE, lean writes). Assumes one
 *    writing process, reliable storage and test-sized data.
 */
object SparkyProfiles {

  @varargs def singleNodeConfig(components: SparkyComponents*): Profile =
    build(ProfileLevel.SINGLE_NODE_CONFIG, components)

  @varargs def planRewrites(components: SparkyComponents*): Profile =
    build(ProfileLevel.PLAN_REWRITES, components)

  @varargs def patchedEngine(components: SparkyComponents*): Profile =
    build(ProfileLevel.PATCHED_ENGINE, components)

  @varargs def of(level: ProfileLevel, components: SparkyComponents*): Profile = build(level, components)

  /**
   * A profile from names, e.g. `fromName("planRewrites", "DELTA_LAKE")` (system properties,
   * build files). `components` is comma-separated; an empty string means no components
   * (`SparkyComponents.NONE`), whereas `"AUTO_DETECT"` detects components from the classpath.
   */
  def fromName(name: String, components: String): Profile = {
    require(name != null && name.trim.nonEmpty, "sparky: profile name must not be null or empty")
    val level = ProfileLevel.fromName(name.trim)
    val rawTokens = Option(components).getOrElse("").split(',').map(_.trim).filter(_.nonEmpty)
    if (rawTokens.isEmpty) {
      buildExplicit(level, Nil)
    } else {
      val compSeq = rawTokens.map { raw =>
        val upper = raw.toUpperCase(java.util.Locale.ROOT)
        try SparkyComponents.valueOf(upper)
        catch {
          case _: IllegalArgumentException =>
            val known = SparkyComponents.values().map(_.name()).mkString(", ")
            throw new IllegalArgumentException(s"sparky: unknown component '$raw' (known: $known)")
        }
      }.toSeq
      build(level, compSeq)
    }
  }

  private def coreGroups(level: ProfileLevel): Seq[ConfGroup] =
    SparkConfGroups.singleNode ++
      (if (level.includes(ProfileLevel.PLAN_REWRITES)) Seq(SparkConfGroups.singleStage) else Nil) ++
      (if (level.includes(ProfileLevel.PATCHED_ENGINE)) Seq(SparkConfGroups.inline, SparkConfGroups.fastRuleExec) else Nil)

  private def build(level: ProfileLevel, components: Seq[SparkyComponents]): Profile = {
    val distinct = components.distinct
    if (distinct.isEmpty) {
      resolveAutoDetect(level, Map.empty)
    } else if (distinct.contains(SparkyComponents.NONE)) {
      require(distinct.size == 1,
        s"sparky: SparkyComponents.NONE cannot be combined with other components (${distinct.mkString(", ")})")
      buildExplicit(level, Nil)
    } else if (distinct.contains(SparkyComponents.AUTO_DETECT)) {
      val explicit = distinct.filter(_.isConcrete)
      resolveAutoDetect(level, Map.empty, explicit)
    } else {
      buildExplicit(level, distinct)
    }
  }

  private def buildExplicit(level: ProfileLevel, components: Seq[SparkyComponents]): Profile = {
    val distinct = components.distinct
    new Profile(level, distinct, coreGroups(level) ++ distinct.flatMap(c => ComponentSupport(c).groups(level)))
  }

  private[sparky] def resolveAutoDetect(
      level: ProfileLevel,
      userOptions: Map[String, String],
      explicitComponents: Seq[SparkyComponents] = Nil): Profile = {
    val detected = ComponentSupport.autoDetect(userOptions, explicitComponents)
    val groups = coreGroups(level) ++ detected.components.flatMap(c => ComponentSupport(c).groups(level))
    new Profile(
      level,
      detected.components,
      groups,
      autoDetected = true,
      autoDetectConflicts = detected.conflictingCatalogs)
  }
}
