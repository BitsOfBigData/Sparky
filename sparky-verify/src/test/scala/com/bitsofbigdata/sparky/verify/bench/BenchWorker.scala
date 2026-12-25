package com.bitsofbigdata.sparky.verify.bench

import java.nio.file.Files

import com.bitsofbigdata.sparky.{JobCounts, JobStats, SparkConfGroups, SparkyComponents, SparkySession}
import com.bitsofbigdata.sparky.delta.DeltaConfGroups
import com.bitsofbigdata.sparky.iceberg.IcebergConfGroups
import org.apache.spark.metrics.source.CodegenMetrics
import org.apache.spark.sql.SparkSession

/**
 * Runs ONE (profile, preset) combination in a fresh JVM and prints one `BENCH_RESULT` line of
 * tab-separated key=value pairs. Fresh JVM per run: the first pipeline run is genuinely cold, the
 * way the first test of a suite is.
 */
object BenchWorker {

  def main(args: Array[String]): Unit = {
    val opts = args.grouped(2).collect { case Array(k, v) => k.stripPrefix("--") -> v }.toMap
    val profile = Profiles.byName(opts("profile"))
    val preset = Preset.byName(opts.getOrElse("preset", "xs"))
    val kind = Scenarios.byName(opts.getOrElse("scenario", Scenarios.enrichMerge.name))
    val iterations = opts.getOrElse("iterations", "10").toInt

    DeltaConfGroups.assertNoTestingFlags()
    val baseDir = Files.createTempDirectory("sparky-bench")
    val t0 = System.nanoTime()
    val spark = session(profile, kind.component, baseDir.resolve("warehouse").toAbsolutePath.toString)
    val bootMs = ms(t0)
    val stats = JobStats.attach(spark.sparkContext)

    val scenario = kind.create(spark, baseDir.toString, preset)
    val t1 = System.nanoTime()
    scenario.setup()
    val setupMs = ms(t1)

    val compilesBefore = CodegenMetrics.METRIC_COMPILATION_TIME.getCount
    val runs = (0 to iterations).map { i =>
      val start = System.nanoTime()
      val (_, counts) = stats.measure(scenario.runBatch(i))
      (ms(start), counts)
    }
    val compiles = CodegenMetrics.METRIC_COMPILATION_TIME.getCount - compilesBefore
    if (opts.get("trace").contains("true")) {
      // Jobs of the last batch: where the remaining fixed cost sits.
      val lastBatchJobs = runs.last._2.jobs.toInt
      stats.jobTraces.takeRight(lastBatchJobs).foreach { t =>
        System.err.println(f"TRACE job=${t.jobId}%4d stages=${t.stages} ${t.durationMs}%5d ms  ${t.description}")
      }
    }
    val (actual, expected) = scenario.checksums()
    spark.stop()

    val (coldMs, coldCounts) = runs.head
    val warm = runs.tail.map(_._1).sorted
    val warmCounts = runs.tail.map(_._2)
    def avg(f: JobCounts => Long): Double = if (warmCounts.isEmpty) 0 else warmCounts.map(f).sum.toDouble / warmCounts.size

    val fields = Seq(
      "scenario" -> kind.name,
      "profile" -> profile.name,
      "preset" -> preset.name,
      "bootMs" -> f"$bootMs%.0f",
      "setupMs" -> f"$setupMs%.0f",
      "coldMs" -> f"$coldMs%.0f",
      "warmMedianMs" -> f"${percentile(warm, 0.5)}%.0f",
      "warmP90Ms" -> f"${percentile(warm, 0.9)}%.0f",
      "coldJobs" -> coldCounts.jobs.toString,
      "jobs" -> f"${avg(_.jobs)}%.1f",
      "stages" -> f"${avg(_.stages)}%.1f",
      "tasks" -> f"${avg(_.tasks)}%.1f",
      "codegenCompiles" -> compiles.toString,
      "rows" -> scenario.expectedRows.toString,
      "checksum" -> actual,
      "verified" -> (actual == expected).toString
    )
    println("BENCH_RESULT " + fields.map { case (k, v) => s"$k=$v" }.mkString("\t"))
    if (actual != expected) sys.exit(2)
  }

  private def session(p: BenchProfile, comp: Option[SparkyComponents], warehouseDir: String): SparkSession = p.sparky(comp) match {
    case None =>
      // stock: exactly what a test suite without sparky would create
      val b = SparkSession.builder().master("local[*]").appName(s"bench-${p.name}")
        .config("spark.sql.warehouse.dir", warehouseDir)
      comp match {
        case Some(SparkyComponents.DELTA_LAKE) =>
          SparkConfGroups.settings(Seq(DeltaConfGroups.wiring)).foreach { case (k, v) => b.config(k, v) }
        case Some(SparkyComponents.ICEBERG) =>
          (SparkConfGroups.settings(Seq(IcebergConfGroups.wiring)) +
            ("spark.sql.catalog.spark_catalog.warehouse" -> warehouseDir)).foreach { case (k, v) => b.config(k, v) }
        case None =>
      }
      b.getOrCreate()
    case Some(profile) =>
      val b = SparkySession.builder().profile(profile).appName(s"bench-${p.name}")
        .config("spark.sql.warehouse.dir", warehouseDir)
      p.master.foreach(m => b.config("spark.master", m))
      b.getOrCreate()
  }

  private def ms(from: Long): Double = (System.nanoTime() - from) / 1e6

  private def percentile(sorted: Seq[Double], q: Double): Double =
    if (sorted.isEmpty) 0 else sorted(math.min(sorted.size - 1, math.ceil(q * sorted.size).toInt - 1).max(0))
}
