package com.bitsofbigdata.sparky

import java.util.ServiceLoader

import com.bitsofbigdata.sparky.internal.JavaCompat._
import scala.util.control.NonFatal

import org.apache.spark.sql.SparkSessionExtensions
import org.slf4j.LoggerFactory

/**
 * Implementation of one [[SparkyComponents]] value, registered in
 * `META-INF/services/com.bitsofbigdata.sparky.ComponentSupport` of the component's module.
 */
@com.bitsofbigdata.sparky.InternalApi
trait ComponentSupport {
  def component: SparkyComponents

  /** Groups (wiring and tuning) the component adds to a profile of `level`. */
  def groups(level: ProfileLevel): Seq[ConfGroup]

  /**
   * True when this component's runtime library (e.g. `delta-spark`, `iceberg-spark-runtime`,
   * `spark-sql-kafka-0-10`) is present on the classpath. Used by `AUTO_DETECT` and [[checkClasspath]].
   */
  def isRuntimeAvailable: Boolean = true

  /** Fails with a readable message when the library itself is missing from the classpath. */
  def checkClasspath(): Unit = ()

  /**
   * True when this component configures `spark.sql.catalog.spark_catalog` (e.g. Delta Lake,
   * Iceberg). At most one catalog-exclusive component can be auto-detected at a time; when several
   * are present and user options do not disambiguate, Sparky logs an error with suggestions.
   */
  def claimsDefaultCatalog: Boolean = false

  /**
   * True when the user's explicit session options already wire this component (e.g. its
   * `spark.sql.catalog.spark_catalog` or `spark.sql.extensions` class). Used by `AUTO_DETECT`
   * to disambiguate when multiple catalog-exclusive components are on the classpath.
   */
  def matchesUserOptions(options: Map[String, String]): Boolean = false

  /** Minimal session wiring (extension + catalog) for stock-mode comparison in `sparky-testkit`. */
  def stockWiringGroup: Option[ConfGroup] = None

  /** Fails fast when environment flags would silently distort timings (e.g. `DELTA_TESTING`). */
  def validateEnvironment(): Unit = ()

  /** Adjusts resolved session options before the session is built (e.g. defaulting catalog warehouse). */
  def adjustOptions(options: Map[String, String]): Map[String, String] = options

  /**
   * Session extensions registered by `SparkySession.builder()` on every profile (including `stock`)
   * whenever this component's Sparky module is on the classpath.
   */
  def registerExtensions(extensions: SparkSessionExtensions): Unit = ()
}

/** Result of classpath auto-detection: resolved components plus any conflicting catalog candidates. */
@com.bitsofbigdata.sparky.InternalApi
final case class AutoDetectResult(
    components: Seq[SparkyComponents],
    conflictingCatalogs: Seq[SparkyComponents]) {
  def hasConflict: Boolean = conflictingCatalogs.size > 1
}

@com.bitsofbigdata.sparky.InternalApi
object ComponentSupport {

  private val log = LoggerFactory.getLogger(getClass)

  private def loader: ClassLoader =
    Option(Thread.currentThread().getContextClassLoader).getOrElse(getClass.getClassLoader)

  private def loaded: Map[SparkyComponents, ComponentSupport] =
    ServiceLoader.load(classOf[ComponentSupport], loader).asScala.map(s => s.component -> s).toMap

  def apply(component: SparkyComponents): ComponentSupport = {
    require(component.isConcrete, s"sparky: $component is a selector, not a concrete component")
    val support = loaded.getOrElse(component, throw new IllegalStateException(
      s"sparky: component $component needs the ${component.artifact()} module on the classpath"))
    support.checkClasspath()
    support
  }

  def find(component: SparkyComponents): Option[ComponentSupport] = loaded.get(component)

  def isAvailable(component: SparkyComponents): Boolean = loaded.contains(component)

  /** Registers every loaded component's always-on session extensions. */
  private[sparky] def registerAllAlwaysOnExtensions(extensions: SparkSessionExtensions): Unit =
    loaded.values.toSeq.sortBy(_.component.ordinal()).foreach(_.registerExtensions(extensions))

  /** True when both the Sparky module and its underlying runtime library are on the classpath. */
  def isRuntimeAvailable(component: SparkyComponents): Boolean =
    loaded.get(component).exists(safeRuntimeAvailable)

  private def safeRuntimeAvailable(support: ComponentSupport): Boolean =
    try support.isRuntimeAvailable
    catch { case NonFatal(_) | _: LinkageError => false }

  /**
   * Detects concrete components whose Sparky module AND runtime library are both on the classpath.
   * Orthogonal components (like `KAFKA`) are always included. Catalog-exclusive components
   * (`DELTA_LAKE`, `ICEBERG`) are included when unambiguous (one present, or disambiguated by
   * `explicitCatalogs` / `userOptions`); otherwise they are reported in `conflictingCatalogs` and
   * omitted so the session does not silently misconfigure `spark_catalog`.
   */
  def autoDetect(
      userOptions: Map[String, String] = Map.empty,
      explicitComponents: Seq[SparkyComponents] = Nil): AutoDetectResult = {
    val all = loaded
    val available = all.values.toSeq
      .filter(safeRuntimeAvailable)
      .sortBy(_.component.ordinal())

    val (catalogs, orthogonal) = available.partition(_.claimsDefaultCatalog)
    val explicitCatalogs = explicitComponents.filter(c => all.get(c).exists(_.claimsDefaultCatalog)).distinct

    val (chosenCatalogs, conflicts) =
      if (explicitCatalogs.nonEmpty) {
        (explicitCatalogs, Nil)
      } else if (catalogs.size <= 1) {
        (catalogs.map(_.component), Nil)
      } else {
        val matched = catalogs.filter(_.matchesUserOptions(userOptions))
        if (matched.size == 1) (Seq(matched.head.component), Nil)
        else (Nil, catalogs.map(_.component))
      }

    val resolved = (explicitComponents ++ chosenCatalogs ++ orthogonal.map(_.component))
      .filter(_.isConcrete)
      .distinct
      .sortBy(_.ordinal())

    AutoDetectResult(resolved, conflicts)
  }

  /** Formats the conflict error + concrete copy-pasteable `.profile(...)` suggestions. */
  def formatConflictMessage(level: ProfileLevel, result: AutoDetectResult): String = {
    val nonCatalog = result.components.filterNot(c => result.conflictingCatalogs.contains(c))
    val conflictNames = result.conflictingCatalogs.map(_.name()).mkString(" and ")
    val loadedDesc = if (nonCatalog.isEmpty) "none" else nonCatalog.map(_.name()).mkString(", ")
    val suggestions = result.conflictingCatalogs.map { catalog =>
      val args = (nonCatalog :+ catalog).map(c => s"SparkyComponents.${c.name()}").mkString(", ")
      s"  .profile(SparkyProfiles.${level.profileName()}($args))"
    }
    val header =
      s"sparky: cannot auto-detect catalog component: both $conflictNames runtimes are on the classpath " +
        s"and both configure spark.sql.catalog.spark_catalog. Continuing without catalog components " +
        s"(loaded: $loadedDesc). Choose one explicitly:"
    (header +: suggestions).mkString("\n")
  }

  /** Logs the conflict error with suggestions at ERROR level. */
  def logConflict(level: ProfileLevel, result: AutoDetectResult): Unit =
    if (result.hasConflict) log.error(formatConflictMessage(level, result))
}
