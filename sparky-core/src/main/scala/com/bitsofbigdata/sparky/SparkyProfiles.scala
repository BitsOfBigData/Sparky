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
   * build files). `components` is comma-separated and may be empty.
   */
  def fromName(name: String, components: String): Profile = {
    require(name != null && name.trim.nonEmpty, "sparky: profile name must not be null or empty")
    val compSeq = Option(components).getOrElse("").split(',').map(_.trim).filter(_.nonEmpty).map { raw =>
      val upper = raw.toUpperCase(java.util.Locale.ROOT)
      try SparkyComponents.valueOf(upper)
      catch {
        case _: IllegalArgumentException =>
          val known = SparkyComponents.values().map(_.name()).mkString(", ")
          throw new IllegalArgumentException(s"sparky: unknown component '$raw' (known: $known)")
      }
    }.toSeq
    build(ProfileLevel.fromName(name.trim), compSeq)
  }

  private def build(level: ProfileLevel, components: Seq[SparkyComponents]): Profile = {
    val distinct = components.distinct
    val core = SparkConfGroups.singleNode ++
      (if (level.includes(ProfileLevel.PLAN_REWRITES)) Seq(SparkConfGroups.singleStage) else Nil) ++
      (if (level.includes(ProfileLevel.PATCHED_ENGINE)) Seq(SparkConfGroups.inline) else Nil)
    new Profile(level, distinct, core ++ distinct.flatMap(c => ComponentSupport(c).groups(level)))
  }
}
