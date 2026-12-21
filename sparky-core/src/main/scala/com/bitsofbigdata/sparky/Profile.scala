package com.bitsofbigdata.sparky

import scala.annotation.varargs
import com.bitsofbigdata.sparky.internal.JavaCompat._

import org.apache.spark.sql.SparkSession

/**
 * A level plus the components it wires in, resolved to named groups of settings. Immutable;
 * built by [[SparkyProfiles]] and applied by [[SparkySession.builder]].
 */
@com.bitsofbigdata.sparky.Stable
final class Profile private[sparky] (
    val level: ProfileLevel,
    val components: Seq[SparkyComponents],
    @(Experimental @scala.annotation.meta.getter) val groups: Seq[ConfGroup],
    val autoDetected: Boolean = false,
    val autoDetectConflicts: Seq[SparkyComponents] = Nil,
    val envConfigured: Boolean = false,
    val sourceDescription: String = "code",
    private[sparky] val explicitComponents: Seq[SparkyComponents] = Nil,
    private[sparky] val droppedGroups: Set[String] = Set.empty,
    private[sparky] val addedGroups: Seq[ConfGroup] = Nil) {

  def name: String = level.profileName()

  @Experimental
  def groupNames: Seq[String] = groups.map(_.name)

  /** Every setting of the profile, including `spark.sparky.profile` / `spark.sparky.components`. */
  @Experimental
  def settings: Map[String, String] =
    SparkConfGroups.settings(groups) +
      (SparkyConf.Profile -> name) +
      (SparkyConf.Components -> components.map(_.name).mkString(","))

  @Experimental
  def settingsAsJava: java.util.Map[String, String] = settings.asJava

  /**
   * The settings a running session can switch with `spark.conf.set` (non-static SQL settings and
   * Sparky's switches). Used to compare stock and profile inside one JVM.
   */
  @Experimental
  def sessionSettings: Map[String, String] = {
    // core groups: non-static spark.sql.* keys; component groups: everything except their static groups
    val (core, componentGroups) = groups.partition(SparkConfGroups.known.contains)
    SparkConfGroups.sessionSettings(core) ++
      SparkConfGroups.settings(componentGroups.filterNot(_.static)) ++
      settings.filter(_._1.startsWith("spark.sparky."))
  }

  /**
   * The profile without some groups (ablation, or opting out of e.g. `codegen` or `local-fs`).
   * On an `envConfigured` profile, groups absent from the environment-selected level are ignored.
   */
  @Experimental
  @varargs def without(groupNames: String*): Profile = {
    if (!envConfigured) {
      val unknown = groupNames.filterNot(this.groupNames.contains)
      require(unknown.isEmpty, s"profile $name has no group ${unknown.mkString(", ")} (groups: ${this.groupNames.mkString(", ")})")
    }
    new Profile(
      level,
      components,
      groups.filterNot(g => groupNames.contains(g.name)),
      autoDetected,
      autoDetectConflicts,
      envConfigured,
      sourceDescription,
      explicitComponents,
      droppedGroups ++ groupNames,
      addedGroups.filterNot(g => groupNames.contains(g.name)))
  }

  /** The profile plus extra groups (e.g. [[SparkConfGroups.singlePassAnalyzer]]); replaces any group with the same name. */
  @Experimental
  @varargs def plus(extra: ConfGroup*): Profile = {
    val extraNames = extra.map(_.name).toSet
    new Profile(
      level,
      components,
      groups.filterNot(g => extraNames.contains(g.name)) ++ extra,
      autoDetected,
      autoDetectConflicts,
      envConfigured,
      sourceDescription,
      explicitComponents,
      droppedGroups -- extraNames,
      addedGroups.filterNot(g => extraNames.contains(g.name)) ++ extra)
  }

  /** Needs an [[InlineSparkContext]], which only [[SparkySession.builder]] creates. */
  @InternalApi
  def needsInlineContext: Boolean = groups.contains(SparkConfGroups.inline)

  /** True when `session` runs with this profile's level and (at least) its components. */
  def isActiveIn(session: SparkSession): Boolean = {
    val conf = session.conf
    conf.getOption(SparkyConf.Profile).contains(name) && {
      val active = conf.getOption(SparkyConf.Components).toSeq.flatMap(_.split(',')).filter(_.nonEmpty).toSet
      components.forall(c => active.contains(c.name))
    } && (!needsInlineContext || session.sparkContext.isInstanceOf[InlineSparkContext])
  }

  override def toString: String =
    s"$name(${components.mkString(", ")})[${groupNames.mkString(", ")}]"

  override def equals(other: Any): Boolean = other match {
    case p: Profile => p.level == level && p.components == components && p.groups == groups
    case _ => false
  }

  override def hashCode: Int = (level, components, groups).hashCode
}
