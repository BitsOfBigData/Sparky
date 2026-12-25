package com.bitsofbigdata.sparky.verify.bench

import com.bitsofbigdata.sparky.{ConfGroup, Profile, ProfileLevel, SparkConfGroups, SparkyComponents, SparkyProfiles}
import com.bitsofbigdata.sparky.delta.DeltaConfGroups
import com.bitsofbigdata.sparky.iceberg.IcebergConfGroups

/**
 * A benchmark profile: a Sparky [[Profile]] (or stock Spark) for Spark-only, Delta, and Iceberg
 * scenarios. `sparky(component)` returns `None` for stock.
 */
final case class BenchProfile(
    name: String,
    description: String,
    sparky: Option[SparkyComponents] => Option[Profile],
    jvmOptions: Seq[String] = Nil,
    /** Run one unmeasured worker first (e.g. to create a class-data-sharing archive). */
    trainingRun: Boolean = false,
    /** Only meaningful for scenarios with a table-format component (Delta or Iceberg). */
    needsComponent: Boolean = false,
    /** Restrict to a specific component when set. */
    onlyForComponent: Option[SparkyComponents] = None,
    /** Master override; profiles without the `execution` group otherwise get local[1]. */
    master: Option[String] = None) {

  def appliesTo(s: ScenarioKind): Boolean =
    onlyForComponent match {
      case Some(c) => s.component.contains(c)
      case None    => !needsComponent || s.component.isDefined
    }
}

object Profiles {
  import SparkConfGroups._

  private val c1 = Seq("-XX:TieredStopAtLevel=1")
  /** AppCDS (JDK 19+): the training run dumps loaded classes, measured runs map them. */
  private def cds(name: String) = Seq("-XX:+AutoCreateSharedArchive", s"-XX:SharedArchiveFile=target/bench/cds-$name-{scenario}.jsa", "-Xlog:cds=off", "-Xlog:cds+dynamic=off")

  private def level(l: ProfileLevel)(comp: Option[SparkyComponents]): Profile =
    SparkyProfiles.of(l, comp.getOrElse(SparkyComponents.NONE))
  private val singleNode    = level(ProfileLevel.SINGLE_NODE_CONFIG) _
  private val planRewrites  = level(ProfileLevel.PLAN_REWRITES) _
  private val patchedEngine = level(ProfileLevel.PATCHED_ENGINE) _

  private def componentTuning(comp: Option[SparkyComponents]): Seq[String] = comp match {
    case Some(SparkyComponents.DELTA_LAKE) => DeltaConfGroups.semanticsPreserving.map(_.name)
    case Some(SparkyComponents.ICEBERG)    => IcebergConfGroups.semanticsPreserving.map(_.name)
    case _                                 => Nil
  }

  private def componentPatched(comp: Option[SparkyComponents]): Seq[String] = comp match {
    case Some(SparkyComponents.DELTA_LAKE) => DeltaConfGroups.patchedEngineOnly.map(_.name)
    case Some(SparkyComponents.ICEBERG)    => IcebergConfGroups.patchedEngineOnly.map(_.name)
    case _                                 => Nil
  }

  private def componentWiring(comp: Option[SparkyComponents]): Set[String] = comp match {
    case Some(SparkyComponents.DELTA_LAKE) => Set(DeltaConfGroups.wiring.name)
    case Some(SparkyComponents.ICEBERG)    => Set(IcebergConfGroups.wiring.name)
    case _                                 => Set.empty
  }

  private def without(p: Profile, names: Seq[String]): Profile = p.without(names.filter(p.groupNames.contains): _*)

  /** Only `groups` (plus component wiring), on stock Spark's master unless overridden. */
  private def only(groups: ConfGroup*)(comp: Option[SparkyComponents]): Profile = {
    val base = singleNode(comp)
    val keep = groups.map(_.name).toSet ++ componentWiring(comp)
    base.without(base.groupNames.filterNot(keep.contains): _*)
  }

  val stock: BenchProfile = BenchProfile("stock", "local[*], Spark/format defaults", _ => None)
  val full: BenchProfile = BenchProfile("patchedEngine", "SparkyProfiles.patchedEngine (inline jobs, driver-side state, in-memory DML)",
    c => Some(patchedEngine(c)))

  /** Cumulative ladder: each step adds one layer on top of the previous one. */
  val ladder: Seq[BenchProfile] = Seq(
    stock,
    BenchProfile("spark-conf", "+ Spark settings (boot, execution, planning, shuffle, events)",
      c => Some(without(singleNode(c), Seq(codegen.name, localFs.name) ++ componentTuning(c)))),
    BenchProfile("spark-conf-nocodegen", "+ interpreted expressions (no Janino)",
      c => Some(without(singleNode(c), Seq(localFs.name) ++ componentTuning(c)))),
    BenchProfile("singleNodeConfig-core", "+ local-fs only (standard sparky-core singleNodeConfig, no component tuning)",
      c => Some(without(singleNode(c), componentTuning(c))), needsComponent = true),
    BenchProfile("singleNodeConfig", "+ component settings = SparkyProfiles.singleNodeConfig",
      c => Some(singleNode(c)), needsComponent = true),
    BenchProfile("planRewrites-core", "+ SingleStageRule (standard sparky-core planRewrites, no component tuning)",
      c => Some(without(planRewrites(c), componentTuning(c))), needsComponent = true),
    BenchProfile("planRewrites", "+ SingleStageRule + component settings = SparkyProfiles.planRewrites",
      c => Some(planRewrites(c))),
    BenchProfile("patchedEngine-core", "+ inline jobs (standard sparky-core patchedEngine, no component tuning or internals)",
      c => Some(without(patchedEngine(c), componentTuning(c) ++ componentPatched(c))), needsComponent = true),
    BenchProfile("patchedEngine-inline", "+ inline jobs + component settings (no component internals replaced)",
      c => Some(without(patchedEngine(c), componentPatched(c))), needsComponent = true),
    full,
    BenchProfile("patchedEngine-cds", "+ JVM AppCDS archive of the loaded classes (training run first)",
      c => Some(patchedEngine(c)), jvmOptions = cds("patched-cds"), trainingRun = true),
    BenchProfile("patchedEngine-cds-c1", "+ JVM -XX:TieredStopAtLevel=1 (C1 JIT only)",
      c => Some(patchedEngine(c)), jvmOptions = cds("patched-cds-c1") ++ c1, trainingRun = true)
  )

  /** Leave-one-out from patchedEngine: what each group is worth in the combination. */
  val ablation: Seq[BenchProfile] = {
    val coreGroups = patchedEngine(None).groupNames.map { g =>
      BenchProfile(s"patchedEngine-without-$g", s"patchedEngine minus group $g",
        c => Some(without(patchedEngine(c), Seq(g))))
    }
    val deltaGroups = patchedEngine(Some(SparkyComponents.DELTA_LAKE)).groupNames
      .filter(g => g.startsWith("delta-") && g != DeltaConfGroups.wiring.name).map { g =>
        BenchProfile(s"patchedEngine-without-$g", s"patchedEngine minus group $g",
          c => Some(without(patchedEngine(c), Seq(g))), onlyForComponent = Some(SparkyComponents.DELTA_LAKE))
      }
    val icebergGroups = patchedEngine(Some(SparkyComponents.ICEBERG)).groupNames
      .filter(g => g.startsWith("iceberg-") && g != IcebergConfGroups.wiring.name).map { g =>
        BenchProfile(s"patchedEngine-without-$g", s"patchedEngine minus group $g",
          c => Some(without(patchedEngine(c), Seq(g))), onlyForComponent = Some(SparkyComponents.ICEBERG))
      }
    coreGroups ++ deltaGroups ++ icebergGroups
  }

  /** Measured, not enabled by default (opt-in or experimental). */
  val experimental: Seq[BenchProfile] = Seq(
    BenchProfile("patchedEngine-single-pass-analyzer", "patchedEngine + Spark 4.2 single-pass analyzer (tentative)",
      c => Some(patchedEngine(c).plus(singlePassAnalyzer))),
    BenchProfile("patchedEngine-det-merge", "patchedEngine + merge.materializeSource=none (deterministic MERGE sources only)",
      c => Some(patchedEngine(c).plus(DeltaConfGroups.deterministicMergeSource)), onlyForComponent = Some(SparkyComponents.DELTA_LAKE))
  )

  /** Stock plus ONE Spark group (still local[*] unless the group is `execution`). */
  val additive: Seq[BenchProfile] =
    SparkConfGroups.singleNode.map(g => BenchProfile(s"stock-plus-${g.name}", s"stock + Spark group ${g.name} only",
      c => Some(only(g)(c)), master = if (g == execution) None else Some("local[*]"))) :+
      BenchProfile("stock-plus-execution-codegen", "stock + Spark groups execution and codegen", c => Some(only(execution, codegen)(c)))

  val all: Seq[BenchProfile] = ladder ++ ablation ++ experimental ++ additive

  def byName(name: String): BenchProfile =
    all.find(_.name == name).getOrElse(throw new IllegalArgumentException(
      s"unknown profile '$name' (known: ${all.map(_.name).mkString(", ")})"))
}
