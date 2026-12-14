package com.bitsofbigdata.sparky.iceberg

import com.bitsofbigdata.sparky.{ComponentSupport, ConfGroup, ProfileLevel, SparkyComponents}

/** [[SparkyComponents.ICEBERG]]: registered through ServiceLoader. */
class IcebergSupport extends ComponentSupport {

  override def component: SparkyComponents = SparkyComponents.ICEBERG

  override def groups(level: ProfileLevel): Seq[ConfGroup] =
    IcebergConfGroups.forLevel(patchedEngine = level.includes(ProfileLevel.PATCHED_ENGINE))

  override def checkClasspath(): Unit = {
    val cl = Option(Thread.currentThread().getContextClassLoader).getOrElse(getClass.getClassLoader)
    try Class.forName(IcebergConfGroups.IcebergExtension, false, cl)
    catch {
      case _: ClassNotFoundException =>
        throw new IllegalStateException(
          "sparky: ICEBERG needs org.apache.iceberg:iceberg-spark-runtime on the classpath (sparky-iceberg declares it Provided)")
    }
  }

  override def adjustOptions(options: Map[String, String]): Map[String, String] = {
    val whKey = "spark.sql.catalog.spark_catalog.warehouse"
    if (options.get("spark.sql.catalog.spark_catalog.type").contains("hadoop") && !options.contains(whKey)) {
      options.get("spark.sql.warehouse.dir").map(wh => options + (whKey -> wh)).getOrElse(options)
    } else options
  }
}
