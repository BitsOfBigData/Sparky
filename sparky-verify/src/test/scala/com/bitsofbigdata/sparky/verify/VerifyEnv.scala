package com.bitsofbigdata.sparky.verify

import java.nio.file.{Files, Path, Paths}

import com.bitsofbigdata.sparky.{Profile, ProfileLevel, SparkyComponents, SparkyProfiles}

/**
 * What this verify JVM runs (build.sbt starts one JVM per profile and area):
 * `-Dsparky.profile=singleNodeConfig|planRewrites|patchedEngine|stock`,
 * `-Dsparky.components=DELTA_LAKE` (or empty), `-Dsparky.report=<dir>`.
 */
object VerifyEnv {

  val profileName: String = sys.props.getOrElse("sparky.profile", "planRewrites").trim

  val components: Seq[SparkyComponents] =
    sys.props.getOrElse("sparky.components", "DELTA_LAKE").split(',').map(_.trim).filter(_.nonEmpty)
      .map(c => SparkyComponents.valueOf(c.toUpperCase)).toSeq

  /** The profile under test; `None` in the `stock` JVM. */
  lazy val profile: Option[Profile] =
    if (profileName.equalsIgnoreCase("stock")) None
    else Some(SparkyProfiles.fromName(profileName, components.map(_.name).mkString(",")))

  def level: Option[ProfileLevel] = profile.map(_.level)

  def includes(l: ProfileLevel): Boolean = level.exists(_.includes(l))

  def has(c: SparkyComponents): Boolean = components.contains(c)

  /** Reports go to `<sparky.report>/<profile>/`. */
  def reportDir: Path =
    Files.createDirectories(Paths.get(sys.props.getOrElse("sparky.report", "target/reports"), profileName))
}
