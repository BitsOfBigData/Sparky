package com.bitsofbigdata.sparky.testkit

import java.nio.file.Path

import com.bitsofbigdata.sparky.internal.JavaCompat._
import scala.util.control.NonFatal

/**
 * Where tests put their tables: `-Dsparky.storage=local` / `SPARKY_STORAGE=local` (default) or
 * `s3`, i.e. one Garage container per JVM (testcontainers, needs Docker; hadoop-aws and
 * testcontainers on the test classpath) reached through Hadoop S3A. Tests ask for paths
 * ([[TestPaths.newPath]]), so the same test runs on both.
 */
@com.bitsofbigdata.sparky.Experimental
object TestStorage {

  val Property = "sparky.storage"
  val EnvVar   = "SPARKY_STORAGE"

  lazy val isS3: Boolean =
    sys.props.get(Property).orElse(sys.env.get(EnvVar)).getOrElse("local").trim.toLowerCase(java.util.Locale.ROOT) match {
      case "" | "local" => false
      case "s3"         => true
      case other        => throw new IllegalArgumentException(s"$Property=$other: expected local or s3")
    }

  def name: String = if (isS3) "s3" else "local"

  lazy val dockerAvailable: Boolean =
    try org.testcontainers.DockerClientFactory.instance().isDockerAvailable
    catch { case NonFatal(_) | _: LinkageError => false }

  /** One Garage container per JVM (testcontainers' reaper removes it when the JVM exits). */
  lazy val s3: S3TestStore = {
    if (!dockerAvailable) throw new IllegalStateException(
      "sparky-testkit: storage=s3 needs Docker (Garage in testcontainers), but Docker is not available")
    val c = new GarageContainer()
    c.start()
    c
  }

  /** Spark settings the session needs for this storage (S3A settings for `s3`). */
  def sparkSettings: Map[String, String] = if (isS3) s3.sparkSettings else Map.empty

  /** Java-friendly [[sparkSettings]]. */
  def sparkSettingsAsJava: java.util.Map[String, String] = sparkSettings.asJava

  /** Applies [[sparkSettings]] to a running session's Hadoop configuration. */
  def configure(spark: org.apache.spark.sql.SparkSession): Unit =
    if (isS3) s3.hadoopSettings.foreach { case (k, v) => spark.sparkContext.hadoopConfiguration.set(k, v) }

  /** A fresh base location (local directory or `s3a://` prefix) named after `prefix`. */
  def newBase(prefix: String): String =
    if (isS3) s"${s3.bucketUri}/$prefix-${System.nanoTime()}"
    else TestPaths.newLocalDir(prefix).toString

  /** A local scratch directory, whatever the storage (files a test reads back itself, reports). */
  def localDir(prefix: String): Path = TestPaths.newLocalDir(prefix)
}
