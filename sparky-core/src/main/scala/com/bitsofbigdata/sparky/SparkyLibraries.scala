package com.bitsofbigdata.sparky

import java.util.ServiceLoader

import com.bitsofbigdata.sparky.internal.JavaCompat._

/**
 * Loads the implementation of a feature that lives in an optional module (`sparky-libs/...`),
 * registered through `ServiceLoader`. When the module is missing, the error says which dependency
 * to add, for sbt, Gradle and Maven.
 */
private[sparky] object SparkyLibraries {

  val Organization = "com.bitsofbigdata"

  /** The version of sparky-core (jar manifest), else a placeholder. */
  def version: String = Option(getClass.getPackage).flatMap(p => Option(p.getImplementationVersion)).getOrElse("<sparky version>")

  def load[T](api: Class[T], feature: String, module: String, needs: String = ""): T = {
    val cl = Option(Thread.currentThread().getContextClassLoader).getOrElse(api.getClassLoader)
    val found =
      try ServiceLoader.load(api, cl).iterator().asScala.toList
      catch {
        case e: java.util.ServiceConfigurationError => throw new IllegalStateException(missingDependency(feature, module, needs), e)
        case e: LinkageError                        => throw new IllegalStateException(missingDependency(feature, module, needs), e)
      }
    found match {
      case impl :: Nil => impl
      case Nil         => throw new IllegalStateException(missingModule(feature, module))
      case many        => throw new IllegalStateException(
        s"sparky: $feature found ${many.size} implementations (${many.map(_.getClass.getName).mkString(", ")}); " +
          s"is $module on the classpath twice?")
    }
  }

  /** The Spark line in artifactIds (`sparky-core-spark_4.2`): the running Spark's major.minor. */
  def sparkLine: String = org.apache.spark.SPARK_VERSION.split('.').take(2).mkString(".")

  /** The Scala binary version in artifactIds (`2.13` or `2.12`). */
  def scalaBinaryVersion: String = scala.util.Properties.versionNumberString.split('.').take(2).mkString(".")

  def missingModule(feature: String, module: String): String = {
    val name     = s"$module-spark_$sparkLine"
    val artifact = s"${name}_$scalaBinaryVersion"
    s"""sparky: $feature needs the module $module, which is not on the classpath. Add it to your build:
       |  sbt:    "$Organization" %% "$name" % "$version" % Test
       |  Gradle: testImplementation("$Organization:$artifact:$version")
       |  Maven:  <dependency><groupId>$Organization</groupId><artifactId>$artifact</artifactId><version>$version</version><scope>test</scope></dependency>
       |(or use sparky-all-spark_$sparkLine to include every module)""".stripMargin
  }

  private def missingDependency(feature: String, module: String, needs: String): String =
    s"sparky: $feature: module $module is on the classpath but could not be loaded" +
      (if (needs.nonEmpty) s"; it needs $needs on the classpath" else "")
}
