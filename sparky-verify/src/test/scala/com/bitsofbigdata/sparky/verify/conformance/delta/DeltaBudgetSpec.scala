package com.bitsofbigdata.sparky.verify.conformance.delta

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import scala.collection.mutable

import com.bitsofbigdata.sparky.JobCounts
import com.bitsofbigdata.sparky.verify.conformance.{CompatEnv, Mode}
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll

/**
 * Scheduler work and wall time of each Delta operation a test typically performs, stock vs nano,
 * on a 10-row table. Each operation runs twice per mode on fresh tables; the second (warm) run is
 * recorded. Report: `target/compat/delta-budget.md`.
 */
class DeltaBudgetSpec extends DeltaDualModeSuite with BeforeAndAfterAll {

  private final case class Cost(counts: JobCounts, ms: Long)
  private val costs = mutable.LinkedHashMap.empty[(String, Mode), Cost]

  private def seed(path: String): Unit = {
    val s = spark
    import s.implicits._
    (1 to 10).map(i => (i, s"v$i")).toDF("id", "v").write.format("delta").save(path)
  }

  private def upserts = {
    val s = spark
    import s.implicits._
    Seq((5, "five"), (11, "eleven")).toDF("id", "v")
  }

  /** Operations on a seeded table at `path` (catalog name `t` points at the same table). */
  private val operationsUnderTest: Seq[(String, (String, String) => Any)] = Seq(
    "create table (10 rows)" -> ((p: String, _: String) => seed(p + "-new")),
    "read + collect" -> ((p: String, _: String) => delta(p).collect()),
    "filtered read + count" -> ((p: String, _: String) => delta(p).where(col("id") > 5).count()),
    "append" -> ((p: String, _: String) => upserts.write.format("delta").mode("append").save(p)),
    "overwrite" -> ((p: String, _: String) => upserts.write.format("delta").mode("overwrite").save(p)),
    "MERGE (upsert)" -> ((p: String, _: String) =>
      table(p).as("t").merge(upserts.as("s"), "t.id = s.id").whenMatched().updateAll().whenNotMatched().insertAll().execute()),
    "UPDATE" -> ((p: String, _: String) => table(p).update(col("id") === 3, Map("v" -> lit("x")))),
    "DELETE" -> ((p: String, _: String) => table(p).delete(col("id") === 4)),
    "SQL INSERT INTO table" -> ((_: String, t: String) => spark.sql(s"INSERT INTO $t VALUES (20, 'twenty')")),
    "SQL MERGE INTO table" -> ((_: String, t: String) => spark.sql(
      s"MERGE INTO $t t USING (SELECT 5 AS id, 'f' AS v) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET *")),
    "history" -> ((p: String, _: String) => table(p).history().collect()),
    "time travel read" -> ((p: String, _: String) => spark.read.format("delta").option("versionAsOf", 0).load(p).collect()),
    "OPTIMIZE" -> ((p: String, _: String) => spark.sql(s"OPTIMIZE delta.`$p`").collect()),
    "VACUUM" -> ((p: String, _: String) => spark.sql(s"VACUUM delta.`$p`").collect())
  )

  operationsUnderTest.foreach { case (name, op) =>
    dualTest(s"budget: $name", singleStage = !name.startsWith("VACUUM")) {
      var last = Cost(JobCounts(0, 0, 0), 0)
      (1 to 2).foreach { _ =>
        val path = newPath("budget")
        val t = newTable("budget")
        seed(path)
        spark.sql(s"CREATE TABLE $t USING delta LOCATION '$path'")
        val start = System.nanoTime()
        val (_, counts) = stats.measure(op(path, t))
        last = Cost(counts, (System.nanoTime() - start) / 1000000)
      }
      costs.synchronized(costs((name, mode)) = last)
    }
  }

  dualTest("commit cost stays flat over 30 appends (no periodic validation or checkpoint jobs in nano)") {
    val path = newPath("flat")
    seed(path)
    val perAppend = (1 to 30).map { i =>
      stats.measure(upserts.write.format("delta").mode("append").save(path))._2.jobs
    }
    // stock: a checkpoint every 10 commits adds jobs; nano: checkpointInterval=100
    if (isProfile) assert(perAppend.distinct.size == 1, perAppend)
    info(s"${mode.name}: jobs per append ${perAppend.mkString(",")}")
  }

  override def afterAll(): Unit = {
    val sb = new StringBuilder
    sb.append("# Delta operation budget: stock vs nano\n\n")
    sb.append("10-row table, `local[4]`, second (warm) run of each operation on a fresh table. ")
    sb.append("Nano uses SparkConfGroups session settings, DeltaConfGroups and SingleStageRule.\n\n")
    sb.append(s"Stock ran with `SPARKY_REFERENCE=${CompatEnv.reference}`.\n\n")
    if (!Mode.all.contains(Mode.Stock))
      sb.append(s"Stock timings are in the `${Mode.owner.profileName()}` report for this run.\n\n")
    sb.append("| operation | stock jobs / stages / tasks | stock ms | nano jobs / stages / tasks | nano ms |\n|---|---|---:|---|---:|\n")
    operationsUnderTest.map(_._1).foreach { name =>
      def show(m: Mode) = costs.get((name, m)).map(c => (s"${c.counts.jobs} / ${c.counts.stages} / ${c.counts.tasks}", c.ms.toString))
        .getOrElse(("-", "-"))
      val (sc, sm) = show(Mode.Stock)
      val (mc, mm) = show(Mode.Profile)
      sb.append(s"| $name | $sc | $sm | $mc | $mm |\n")
    }
    val dir = Paths.get(com.bitsofbigdata.sparky.verify.VerifyEnv.reportDir.toString)
    Files.createDirectories(dir)
    Files.write(dir.resolve("delta-budget.md"), sb.toString.getBytes(StandardCharsets.UTF_8))
  }
}
