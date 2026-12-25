package com.bitsofbigdata.sparky.verify.e2e.iot

import java.nio.charset.StandardCharsets

import scala.collection.mutable

import com.bitsofbigdata.sparky.verify.e2e.E2ETimings
import com.bitsofbigdata.sparky.testkit.{DeltaTesting, SparkyTestSession, TestStorage}
import com.bitsofbigdata.sparky.testkit.TestPaths.newPath
import com.bitsofbigdata.sparky.verify.VerifyEnv
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.funsuite.AnyFunSuite

/**
 * The IoT pipeline end to end, graded against [[IotFixture]]'s ground truth. The profile is the
 * JVM's (`-Dsparky.profile`, `stock` included; one forked JVM per profile), the storage too
 * (`-Dsparky.storage=local|s3`). The pipeline runs `runs` times on fresh locations: run 1 is cold
 * (first Delta/streaming use in the JVM), the rest warm. Phase timings go to
 * `<report dir>/e2e/<profile>-<storage>.jsonl`.
 */
class IotE2ESpec extends AnyFunSuite {

  private lazy val spark: SparkSession = SparkyTestSession.getOrCreate()

  private def readDelta(path: String): DataFrame = DeltaTesting.readDelta(spark, path)

  protected def runs: Int = 3

  import IotFixture._

  private def writeLanding(dir: String, lines: Seq[String]): String = {
    val path = new Path(dir, "part-00000.json")
    val fs = path.getFileSystem(spark.sparkContext.hadoopConfiguration)
    val out = fs.create(path, true)
    try out.write(lines.mkString("", "\n", "\n").getBytes(StandardCharsets.UTF_8))
    finally out.close()
    dir
  }

  /** Simulates a crash after the sink commit of the newest micro-batch, before its checkpoint commit. */
  private def loseLastCheckpointCommit(checkpoint: String): Unit = {
    val commits = new Path(checkpoint, "commits")
    val fs: FileSystem = commits.getFileSystem(spark.sparkContext.hadoopConfiguration)
    val last = fs.listStatus(commits).map(_.getPath.getName).filter(_.forall(_.isDigit)).map(_.toLong).max
    fs.delete(new Path(commits, last.toString), false)
    fs.delete(new Path(commits, s".$last.crc"), false)
  }

  private def runPipeline(run: Int): Unit = {
    val base = newPath(s"run-$run")
    val paths = IotPaths(base)
    val landing = s"$base/_landing"
    val m1 = writeLanding(s"$landing/meters-1", metersBatch1.map(meterJson))
    val m2 = writeLanding(s"$landing/meters-2", metersBatch2.map(meterJson))
    val ra = writeLanding(s"$landing/readings-a", readingsA.map(readingJson))
    val rb = writeLanding(s"$landing/readings-b", readingsB.map(readingJson))

    val phases = mutable.LinkedHashMap.empty[String, Long]
    def phase(name: String)(body: => Unit): Unit = {
      val t = System.nanoTime()
      body
      phases(name) = (System.nanoTime() - t) / 1000000
    }

    phase("meters batch 1 -> MERGE devices")(IotPipeline.runMeters(spark, m1, paths))
    phase("readings A -> join devices -> append")(IotPipeline.runReadings(spark, ra, paths))
    phase("stream: device stats (first run)")(IotPipeline.runDeviceStats(spark, paths))
    phase("meters batch 2 -> MERGE devices")(IotPipeline.runMeters(spark, m2, paths))
    phase("readings B -> join devices -> append")(IotPipeline.runReadings(spark, rb, paths))
    phase("stream: device stats (incremental)")(IotPipeline.runDeviceStats(spark, paths))
    loseLastCheckpointCommit(paths.statsCheckpoint)
    phase("stream: replay after crash (idempotent)")(IotPipeline.runDeviceStats(spark, paths))
    phase("daily aggregates -> overwrite")(IotPipeline.runAggregates(spark, paths, asOf, aggregateDays))

    verify(paths)
    E2ETimings.record(VerifyEnv.profileName, TestStorage.name, run, phases.toSeq)
  }

  private def verify(paths: IotPaths): Unit = {
    val sites = readDelta(paths.devices).collect().map(r => r.getString(0) -> r.getString(1)).toMap
    assert(sites == expectedSites)

    val perSite = readDelta(paths.readings).groupBy("site").count().collect()
      .map(r => Option(r.getString(0)).getOrElse("<null>") -> r.getLong(1)).toMap
    assert(perSite == expectedReadingsPerSite)

    val aggs = readDelta(paths.aggregates).collect().map { r =>
      (r.getAs[String]("device_id"), r.getAs[String]("site"), r.getAs[java.sql.Date]("day").toLocalDate) ->
        (r.getAs[Double]("avg_value"), r.getAs[Long]("num_readings"))
    }.toMap
    assert(aggs.keySet == expectedAggregates.keySet)
    expectedAggregates.foreach { case (k, (avg, n)) =>
      assert(aggs(k)._2 == n, s"$k count")
      assert(math.abs(aggs(k)._1 - avg) < 1e-9, s"$k avg ${aggs(k)._1} != $avg")
    }

    val stats = readDelta(paths.deviceStats).collect().map { r =>
      r.getAs[String]("device_id") -> (r.getAs[Long]("n"), r.getAs[Double]("total"), r.getAs[java.sql.Timestamp]("last_ts").getTime)
    }.toMap
    val expected = expectedStats(readings)
    assert(stats.keySet == expected.keySet)
    expected.foreach { case (d, (n, total, last)) =>
      assert(stats(d)._1 == n, s"$d: count ${stats(d)._1} != $n (a replayed batch applied twice?)")
      assert(math.abs(stats(d)._2 - total) < 1e-6, s"$d total")
      assert(stats(d)._3 == last, s"$d last_ts")
    }
  }

  test("IoT pipeline: meters MERGE, enrichment join, streaming stats with crash replay, daily aggregates") {
    (1 to runs).foreach(runPipeline)
  }
}
