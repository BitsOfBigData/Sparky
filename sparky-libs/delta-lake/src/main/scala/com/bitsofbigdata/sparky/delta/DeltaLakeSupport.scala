package com.bitsofbigdata.sparky.delta

import scala.util.control.NonFatal

import com.bitsofbigdata.sparky.{ComponentSupport, ConfGroup, ProfileLevel, SparkyComponents}

/** [[SparkyComponents.DELTA_LAKE]]: registered through ServiceLoader. */
@com.bitsofbigdata.sparky.InternalApi
class DeltaLakeSupport extends ComponentSupport {

  override def component: SparkyComponents = SparkyComponents.DELTA_LAKE

  override def groups(level: ProfileLevel): Seq[ConfGroup] =
    if (level == ProfileLevel.STOCK) stockWiringGroup.toSeq
    else DeltaConfGroups.forLevel(patchedEngine = level.includes(ProfileLevel.PATCHED_ENGINE))

  override def claimsDefaultCatalog: Boolean = true

  override def isRuntimeAvailable: Boolean = {
    val cl = Option(Thread.currentThread().getContextClassLoader).getOrElse(getClass.getClassLoader)
    try { Class.forName(DeltaConfGroups.DeltaExtension, false, cl); true }
    catch { case NonFatal(_) | _: LinkageError => false }
  }

  override def checkClasspath(): Unit =
    if (!isRuntimeAvailable) {
      throw new IllegalStateException(
        "sparky: DELTA_LAKE needs io.delta:delta-spark on the classpath (sparky-delta-lake declares it Provided)")
    }

  override def matchesUserOptions(options: Map[String, String]): Boolean =
    options.get("spark.sql.catalog.spark_catalog").exists(_.contains(DeltaConfGroups.DeltaCatalog)) ||
      options.get("spark.sql.extensions").exists(_.contains(DeltaConfGroups.DeltaExtension))

  override def stockWiringGroup: Option[ConfGroup] = Some(DeltaConfGroups.wiring)

  override def validateEnvironment(): Unit = DeltaConfGroups.assertNoTestingFlags()
}
