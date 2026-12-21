package com.bitsofbigdata.sparky.iceberg

import scala.util.control.NonFatal

import com.bitsofbigdata.sparky.{ComponentSupport, ConfGroup, ProfileLevel, SparkyComponents}

/** [[SparkyComponents.ICEBERG]]: registered through ServiceLoader. */
@com.bitsofbigdata.sparky.InternalApi
class IcebergSupport extends ComponentSupport {

  override def component: SparkyComponents = SparkyComponents.ICEBERG

  override def groups(level: ProfileLevel): Seq[ConfGroup] =
    if (level == ProfileLevel.STOCK) stockWiringGroup.toSeq
    else IcebergConfGroups.forLevel(patchedEngine = level.includes(ProfileLevel.PATCHED_ENGINE))

  override def claimsDefaultCatalog: Boolean = true

  override def isRuntimeAvailable: Boolean = {
    val cl = Option(Thread.currentThread().getContextClassLoader).getOrElse(getClass.getClassLoader)
    try { Class.forName(IcebergConfGroups.IcebergExtension, false, cl); true }
    catch { case NonFatal(_) | _: LinkageError => false }
  }

  override def checkClasspath(): Unit =
    if (!isRuntimeAvailable) {
      throw new IllegalStateException(
        "sparky: ICEBERG needs org.apache.iceberg:iceberg-spark-runtime on the classpath (sparky-iceberg declares it Provided)")
    }

  override def matchesUserOptions(options: Map[String, String]): Boolean =
    options.exists { case (k, v) =>
      (k.startsWith("spark.sql.catalog.") && !k.stripPrefix("spark.sql.catalog.").contains('.') &&
        (v.contains(IcebergConfGroups.IcebergSessionCatalog) || v.contains(IcebergConfGroups.IcebergCatalog))) ||
        (k == "spark.sql.extensions" && v.contains(IcebergConfGroups.IcebergExtension))
    }

  override def stockWiringGroup: Option[ConfGroup] = Some(IcebergConfGroups.wiring)

  override def adjustOptions(options: Map[String, String]): Map[String, String] = {
    val sparkCatPrefix = "spark.sql.catalog.spark_catalog."
    val catalogPrefix = "spark.sql.catalog."

    // Mirror active Sparky Iceberg catalog settings (caching, NoOpMetricsReporter, table-default.*)
    // from `spark_catalog` onto every user-configured named Iceberg catalog (e.g. `local`, `iceberg`),
    // without overriding any key the user set explicitly.
    val mirrorableSuffixes: Seq[(String, String)] = options.toSeq.collect {
      case (k, v) if k.startsWith(sparkCatPrefix) =>
        val suffix = k.stripPrefix(sparkCatPrefix)
        suffix -> v
    }.filter { case (suffix, _) =>
      suffix == "cache-enabled" ||
        suffix == "io.manifest.cache-enabled" ||
        suffix == "metrics-reporter-impl" ||
        suffix.startsWith("table-default.")
    }

    val namedIcebergCatalogs: Seq[String] = options.toSeq.collect {
      case (k, v)
          if k.startsWith(catalogPrefix) &&
            !k.stripPrefix(catalogPrefix).contains('.') &&
            k.stripPrefix(catalogPrefix) != "spark_catalog" &&
            (v == IcebergConfGroups.IcebergCatalog || v == IcebergConfGroups.IcebergSessionCatalog) =>
        k.stripPrefix(catalogPrefix)
    }

    var adjusted = options
    namedIcebergCatalogs.foreach { cat =>
      val p = s"$catalogPrefix$cat."
      mirrorableSuffixes.foreach { case (suffix, value) =>
        val targetKey = p + suffix
        if (!adjusted.contains(targetKey)) adjusted += (targetKey -> value)
      }
      val whKey = p + "warehouse"
      if (adjusted.get(p + "type").contains("hadoop") && !adjusted.contains(whKey)) {
        adjusted.get("spark.sql.warehouse.dir").foreach(wh => adjusted += (whKey -> wh))
      }
    }

    val defaultWhKey = sparkCatPrefix + "warehouse"
    if (adjusted.get(sparkCatPrefix + "type").contains("hadoop") && !adjusted.contains(defaultWhKey)) {
      adjusted.get("spark.sql.warehouse.dir").foreach(wh => adjusted += (defaultWhKey -> wh))
    }
    adjusted
  }
}
