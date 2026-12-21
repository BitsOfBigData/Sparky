package com.bitsofbigdata.sparky

import scala.annotation.varargs

/**
 * The profiles. Each level contains the previous one; components add their own tuning per level.
 *
 * {{{
 *   SparkySession.builder().getOrCreate()                                        // SPARKY_PROFILE, else planRewrites
 *   SparkySession.builder().profile(SparkyProfiles.patchedEngine()).getOrCreate() // always patchedEngine
 *   SparkySession.builder().profile(SparkyProfiles.envConfigured(SparkyProfiles.patchedEngine())).getOrCreate()
 * }}}
 *
 *  - [[stock]]: plain Spark (`local[*]`), active component wiring.
 *  - [[singleNodeConfig]]: Spark settings only, tuned for tiny data on one node (CI). Stock semantics.
 *  - [[planRewrites]]: + plan rewrite rules ([[SingleStageRule]], `fast-rule-exec`): one stage, one task per query.
 *    Same results as stock Spark (checked by the conformance suite before every release).
 *  - [[patchedEngine]]: + replaced Spark internals (inline jobs without the DAGScheduler; with
 *    Delta/Iceberg: driver-side table state, in-memory MERGE/UPDATE/DELETE, lean writes). Assumes one
 *    writing process, reliable storage and test-sized data.
 */
@com.bitsofbigdata.sparky.Stable
object SparkyProfiles {

  val ProfileProperty = "sparky.profile"
  val ProfileEnvVar   = "SPARKY_PROFILE"

  @varargs def stock(components: SparkyComponents*): Profile =
    build(ProfileLevel.STOCK, components)

  @varargs def singleNodeConfig(components: SparkyComponents*): Profile =
    build(ProfileLevel.SINGLE_NODE_CONFIG, components)

  @varargs def planRewrites(components: SparkyComponents*): Profile =
    build(ProfileLevel.PLAN_REWRITES, components)

  @varargs def patchedEngine(components: SparkyComponents*): Profile =
    build(ProfileLevel.PATCHED_ENGINE, components)

  @varargs def of(level: ProfileLevel, components: SparkyComponents*): Profile = build(level, components)

  /**
   * Selects the profile from `-Dsparky.profile` or `SPARKY_PROFILE`, falling back to `planRewrites()`
   * when neither is set.
   */
  def envConfigured(): Profile = envConfigured(planRewrites())

  /**
   * Selects the profile from `-Dsparky.profile` or `SPARKY_PROFILE`, falling back to `default` when
   * neither is set. When the environment chooses another level, `default`'s components and any
   * `.without(...)` / `.plus(...)` adjustments are preserved (missing groups on the chosen level
   * are ignored).
   */
  def envConfigured(default: Profile): Profile = {
    require(default != null, "sparky: default profile must not be null")
    envProfileRequest match {
      case Some((envLevel, source)) =>
        rebuildForLevel(default, envLevel, envConfigured = true, sourceDescription = source)
      case None =>
        new Profile(
          default.level,
          default.components,
          default.groups,
          default.autoDetected,
          default.autoDetectConflicts,
          envConfigured = true,
          sourceDescription = "default",
          explicitComponents = default.explicitComponents,
          droppedGroups = default.droppedGroups,
          addedGroups = default.addedGroups)
    }
  }

  /** Reads `-Dsparky.profile` (first) or `SPARKY_PROFILE`, validating against all four profile names. */
  private[sparky] def envProfileRequest: Option[(ProfileLevel, String)] = {
    val fromProp = sys.props.get(ProfileProperty).map(_.trim).filter(_.nonEmpty).map(v => (v, s"-D$ProfileProperty"))
    val fromEnv  = sys.env.get(ProfileEnvVar).map(_.trim).filter(_.nonEmpty).map(v => (v, ProfileEnvVar))
    fromProp.orElse(fromEnv).map { case (raw, source) => (ProfileLevel.fromName(raw), source) }
  }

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

  /**
   * Bridge for Python (`sparky-pyspark`): builds a profile with an already-resolved level and
   * source description so Python's `--sparky-profile` / `SPARKY_PROFILE` resolution stays exact.
   */
  @InternalApi
  def forResolved(
      name: String,
      components: String,
      envConfigured: Boolean,
      sourceDescription: String): Profile = {
    val base = fromName(name, components)
    new Profile(
      base.level,
      base.components,
      base.groups,
      base.autoDetected,
      base.autoDetectConflicts,
      envConfigured = envConfigured,
      sourceDescription = sourceDescription,
      explicitComponents = base.explicitComponents,
      droppedGroups = base.droppedGroups,
      addedGroups = base.addedGroups)
  }

  private def coreGroups(level: ProfileLevel): Seq[ConfGroup] =
    if (level == ProfileLevel.STOCK) Nil
    else SparkConfGroups.singleNode ++
      (if (level.includes(ProfileLevel.PLAN_REWRITES)) Seq(SparkConfGroups.singleStage, SparkConfGroups.fastRuleExec) else Nil) ++
      (if (level.includes(ProfileLevel.PATCHED_ENGINE)) Seq(SparkConfGroups.inline) else Nil)

  private def componentGroups(level: ProfileLevel, c: SparkyComponents): Seq[ConfGroup] =
    if (level == ProfileLevel.STOCK) ComponentSupport(c).stockWiringGroup.toSeq
    else ComponentSupport(c).groups(level)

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

  private def buildExplicit(
      level: ProfileLevel,
      components: Seq[SparkyComponents],
      envConfigured: Boolean = false,
      sourceDescription: String = "code"): Profile = {
    val distinct = components.distinct
    new Profile(
      level,
      distinct,
      coreGroups(level) ++ distinct.flatMap(c => componentGroups(level, c)),
      autoDetected = false,
      autoDetectConflicts = Nil,
      envConfigured = envConfigured,
      sourceDescription = sourceDescription,
      explicitComponents = distinct)
  }

  private def rebuildForLevel(
      template: Profile,
      level: ProfileLevel,
      envConfigured: Boolean,
      sourceDescription: String): Profile = {
    val base =
      if (template.autoDetected) {
        resolveAutoDetect(level, Map.empty, template.explicitComponents, envConfigured, sourceDescription)
      } else {
        buildExplicit(level, template.components, envConfigured, sourceDescription)
      }
    val afterDrop =
      if (template.droppedGroups.isEmpty) base
      else base.without(template.droppedGroups.toSeq: _*)
    if (template.addedGroups.isEmpty) afterDrop
    else afterDrop.plus(template.addedGroups: _*)
  }

  private[sparky] def resolveAutoDetect(
      level: ProfileLevel,
      userOptions: Map[String, String],
      explicitComponents: Seq[SparkyComponents] = Nil,
      envConfigured: Boolean = false,
      sourceDescription: String = "code"): Profile = {
    val detected = ComponentSupport.autoDetect(userOptions, explicitComponents)
    val groups = coreGroups(level) ++ detected.components.flatMap(c => componentGroups(level, c))
    new Profile(
      level,
      detected.components,
      groups,
      autoDetected = true,
      autoDetectConflicts = detected.conflictingCatalogs,
      envConfigured = envConfigured,
      sourceDescription = sourceDescription,
      explicitComponents = explicitComponents)
  }
}
