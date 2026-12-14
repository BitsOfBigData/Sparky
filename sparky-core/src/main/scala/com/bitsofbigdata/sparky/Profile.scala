package com.bitsofbigdata.sparky

import scala.annotation.varargs
import scala.jdk.CollectionConverters._

import org.apache.spark.sql.SparkSession

/**
 * A level plus the components it wires in, resolved to named groups of settings. Immutable;
 * built by [[SparkyProfiles]] and applied by [[SparkySession.builder]] (or as JVM options with
 * [[javaOptions]] for code that creates its own session).
 */
final class Profile private[sparky] (
    val level: ProfileLevel,
    val components: Seq[SparkyComponents],
    val groups: Seq[ConfGroup],
    val autoDetected: Boolean = false,
    val autoDetectConflicts: Seq[SparkyComponents] = Nil) {

  def name: String = level.profileName()

  def groupNames: Seq[String] = groups.map(_.name)

  /** Every setting of the profile, including `spark.sparky.profile` / `spark.sparky.components`. */
  def settings: Map[String, String] =
    SparkConfGroups.settings(groups) +
      (SparkyConf.Profile -> name) +
      (SparkyConf.Components -> components.map(_.name).mkString(","))

  def settingsAsJava: java.util.Map[String, String] = settings.asJava

  /**
   * The settings a running session can switch with `spark.conf.set` (non-static SQL settings and
   * Sparky's switches). Used to compare stock and profile inside one JVM.
   */
  def sessionSettings: Map[String, String] = {
    // core groups: non-static spark.sql.* keys; component groups: everything except their static groups
    val (core, componentGroups) = groups.partition(SparkConfGroups.known.contains)
    SparkConfGroups.sessionSettings(core) ++
      SparkConfGroups.settings(componentGroups.filterNot(_.static)) ++
      settings.filter(_._1.startsWith("spark.sparky."))
  }

  /** The profile without some groups (ablation, or opting out of e.g. `codegen` or `local-fs`). */
  @varargs def without(groupNames: String*): Profile = {
    val unknown = groupNames.filterNot(this.groupNames.contains)
    require(unknown.isEmpty, s"profile $name has no group ${unknown.mkString(", ")} (groups: ${this.groupNames.mkString(", ")})")
    new Profile(level, components, groups.filterNot(g => groupNames.contains(g.name)), autoDetected, autoDetectConflicts)
  }

  /** The profile plus extra groups (e.g. [[SparkConfGroups.singlePassAnalyzer]]); replaces any group with the same name. */
  @varargs def plus(extra: ConfGroup*): Profile = {
    val extraNames = extra.map(_.name).toSet
    new Profile(level, components, groups.filterNot(g => extraNames.contains(g.name)) ++ extra, autoDetected, autoDetectConflicts)
  }

  /** Needs an [[InlineSparkContext]], which only [[SparkySession.builder]] creates. */
  def needsInlineContext: Boolean = groups.contains(SparkConfGroups.inline)

  /**
   * The profile as `-Dspark.*` JVM options: `SparkConf` loads `spark.*` system properties, and the
   * Sparky extensions load through ServiceLoader, so unchanged `SparkSession.builder().getOrCreate()`
   * code runs with the profile. Not possible when `inline` is enabled (needs its own SparkContext).
   */
  def javaOptions: Seq[String] = {
    require(!needsInlineContext,
      s"sparky: profile $name needs SparkySession.builder() (inline execution cannot be activated through JVM options; use without(\"inline\") or planRewrites)")
    if (autoDetectConflicts.size > 1) {
      ComponentSupport.logConflict(level, AutoDetectResult(components, autoDetectConflicts))
    }
    SparkConfGroups.javaOptions(settings)
  }

  def javaOptionsAsJava: java.util.List[String] = javaOptions.asJava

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
