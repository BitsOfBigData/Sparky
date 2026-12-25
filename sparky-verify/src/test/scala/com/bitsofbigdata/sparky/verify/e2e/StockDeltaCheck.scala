package com.bitsofbigdata.sparky.verify.e2e

import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.concurrent.TimeUnit

import com.bitsofbigdata.sparky.internal.JavaCompat._

import io.delta.tables.DeltaTable
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.delta.DeltaLog

/** Order-independent content fingerprint of a table: row count and a hash of the sorted rows. */
object TableFingerprint {
  def of(df: DataFrame): String = {
    val lines = df.collect().map(_.toString).sorted
    val digest = MessageDigest.getInstance("SHA-256").digest(lines.mkString("\n").getBytes(StandardCharsets.UTF_8))
    s"${lines.length}:${digest.take(12).map("%02x".format(_)).mkString}"
  }
}

/**
 * Runs in its own JVM with stock Spark and stock Delta (no nano code on the session), against
 * tables written by nano:
 *
 *  - `verify <path>...`: for every version of every table, Delta reconstructs the state with its
 *    own queries and checks it against the `.crc` checksum nano's commits wrote
 *    (`Snapshot.validateChecksum`, mismatches fatal); then prints `FP <path> <fingerprint>`.
 *  - `write <devicesPath>`: continues the devices table with stock Delta (MERGE + append) under
 *    Delta's strictest commit verification, then prints the new fingerprint.
 */
object StockDeltaCheck {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .master("local[2]")
      .appName("stock-delta-check")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.databricks.delta.checksum.mismatch.fatal", "true")
      .config("spark.databricks.delta.incremental.commit.forceVerifyInTests", "true")
      .config("spark.databricks.delta.allFilesInCrc.verificationMode.enabled", "true")
      .getOrCreate()
    try {
      args.toList match {
        case "verify" :: paths =>
          paths.foreach { path =>
            val log = DeltaLog.forTable(spark, path)
            val latest = log.update().version
            (0L to latest).foreach { v =>
              val snapshot = log.getSnapshotAt(v)
              if (!snapshot.validateChecksum(Map("context" -> "stockDeltaCheck")))
                throw new IllegalStateException(s"checksum mismatch: $path version $v")
            }
            println(s"FP $path ${TableFingerprint.of(spark.read.format("delta").load(path))}")
          }
        case "write" :: devices :: Nil =>
          import spark.implicits._
          DeltaTable.forPath(spark, devices).as("t")
            .merge(Seq(("dev-01", "site-stock", true), ("dev-stock", "site-s", false)).toDF("device_id", "site", "active").as("s"),
              "t.device_id = s.device_id")
            .whenMatched().updateAll().whenNotMatched().insertAll().execute()
          Seq(("dev-stock-2", "site-s", true)).toDF("device_id", "site", "active")
            .write.format("delta").mode("append").save(devices)
          DeltaLog.forTable(spark, devices).update().validateChecksum(Map("context" -> "stockDeltaCheck"))
          println(s"FP $devices ${TableFingerprint.of(spark.read.format("delta").load(devices))}")
        case other =>
          throw new IllegalArgumentException(s"usage: verify <path>... | write <devicesPath>; got $other")
      }
    } finally spark.stop()
  }

  /** Runs this object's `main` in a new JVM (same classpath and JVM options but a small heap, engine stock); returns its FP lines. */
  def runInStockJvm(args: String*): Map[String, String] = {
    val java = ProcessHandle.current().info().command().orElseThrow()
    val jvmOptions = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala.toSeq
      .filterNot(o => o.startsWith("-Dsparky.profile") || o.startsWith("-Xmx") || o.startsWith("-agentlib") || o.startsWith("-javaagent"))
    val command = Seq(java) ++ jvmOptions ++ Seq("-Xmx768m", "-Dsparky.profile=stock", "-cp", System.getProperty("java.class.path"),
      getClass.getName.stripSuffix("$")) ++ args
    val process = new ProcessBuilder(command: _*).redirectErrorStream(true).start()
    val output = scala.io.Source.fromInputStream(process.getInputStream, "UTF-8").getLines().toList
    if (!process.waitFor(5, TimeUnit.MINUTES)) { process.destroyForcibly(); throw new IllegalStateException("stock JVM timed out") }
    if (process.exitValue() != 0)
      throw new IllegalStateException(s"stock JVM failed (exit ${process.exitValue()}):\n${output.takeRight(60).mkString("\n")}")
    output.collect { case l if l.startsWith("FP ") => l.split(" ") match { case Array(_, p, fp) => p -> fp } }.toMap
  }
}
