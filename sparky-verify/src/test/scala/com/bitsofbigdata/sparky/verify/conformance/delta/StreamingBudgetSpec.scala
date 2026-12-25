package com.bitsofbigdata.sparky.verify.conformance.delta

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import scala.collection.mutable

import com.bitsofbigdata.sparky.JobCounts
import com.bitsofbigdata.sparky.verify.conformance.{CompatEnv, Mode}
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{DataStreamWriter, Trigger}
import org.scalatest.BeforeAndAfterAll

/**
 * Cost of one `Trigger.AvailableNow` run (start, one micro-batch of 5 rows, stop) per query
 * shape, stock vs nano. Each query runs 3 times on the same checkpoint (new data each time);
 * the last run is recorded. Report: `target/compat/streaming-budget.md`.
 */
class StreamingBudgetSpec extends DeltaDualModeSuite with BeforeAndAfterAll {

  private final case class Cost(counts: JobCounts, ms: Long)
  private val costs = mutable.LinkedHashMap.empty[(String, Mode), Cost]

  private def appendEvents(path: String, run: Int): Unit = {
    val s = spark
    import s.implicits._
    (0 until 5).map(i => (run * 10 + i, s"k${i % 2}", run * 20L + i)).toDF("id", "k", "ts_s")
      .withColumn("ts", timestamp_seconds(col("ts_s"))).drop("ts_s")
      .write.format("delta").mode("append").save(path)
  }

  private def toDelta(out: String, mode: String)(w: DataStreamWriter[Row]) =
    w.format("delta").outputMode(mode).option("path", out)

  private val shapes: Seq[(String, DataFrame => DataFrame, String => DataStreamWriter[Row] => DataStreamWriter[Row])] = Seq(
    ("Delta -> Delta (stateless)", identity[DataFrame], out => toDelta(out, "append")),
    ("windowed count with watermark (stateful)",
      _.withWatermark("ts", "5 seconds").groupBy(window(col("ts"), "10 seconds"), col("k")).count()
        .select(col("window.start").as("start"), col("k"), col("count")),
      out => toDelta(out, "append")),
    ("dropDuplicates (stateful)", _.dropDuplicates("id"), out => toDelta(out, "append")),
    ("foreachBatch MERGE", identity[DataFrame], out => _.foreachBatch { (batch: DataFrame, _: Long) =>
      io.delta.tables.DeltaTable.forPath(batch.sparkSession, out).as("t")
        .merge(batch.select("id", "k").as("s"), "t.id = s.id").whenMatched().updateAll().whenNotMatched().insertAll().execute()
      ()
    })
  )

  shapes.foreach { case (name, query, sink) =>
    dualTest(s"streaming budget: $name") {
      val (src, out, cp) = (newPath("src"), newPath("out"), newPath("cp"))
      if (name.startsWith("foreachBatch")) spark.range(0).selectExpr("cast(id as int) id", "'' k").write.format("delta").save(out)
      var last = Cost(JobCounts(0, 0, 0), 0)
      (1 to 3).foreach { run =>
        appendEvents(src, run)
        val start = System.nanoTime()
        val (_, counts) = stats.measure {
          val q = sink(out)(query(spark.readStream.format("delta").load(src)).writeStream
            .option("checkpointLocation", cp).trigger(Trigger.AvailableNow())).start()
          q.awaitTermination()
          q.exception.foreach(e => throw e)
        }
        last = Cost(counts, (System.nanoTime() - start) / 1000000)
      }
      costs.synchronized(costs((name, mode)) = last)
    }
  }

  override def afterAll(): Unit = {
    val sb = new StringBuilder
    sb.append("# Streaming budget: stock vs nano\n\n")
    sb.append("One `Trigger.AvailableNow` run (query start, one 5-row micro-batch, stop) on an existing checkpoint; third run recorded.\n\n")
    sb.append(s"Stock ran with `SPARKY_REFERENCE=${CompatEnv.reference}`.\n\n")
    if (!Mode.all.contains(Mode.Stock))
      sb.append(s"Stock timings are in the `${Mode.owner.profileName()}` report for this run.\n\n")
    sb.append("| query | stock jobs / stages / tasks | stock ms | nano jobs / stages / tasks | nano ms |\n|---|---|---:|---|---:|\n")
    shapes.map(_._1).foreach { name =>
      def show(m: Mode) = costs.get((name, m)).map(c => (s"${c.counts.jobs} / ${c.counts.stages} / ${c.counts.tasks}", c.ms.toString))
        .getOrElse(("-", "-"))
      val (sc, sm) = show(Mode.Stock)
      val (mc, mm) = show(Mode.Profile)
      sb.append(s"| $name | $sc | $sm | $mc | $mm |\n")
    }
    val dir = Paths.get(com.bitsofbigdata.sparky.verify.VerifyEnv.reportDir.toString)
    Files.createDirectories(dir)
    Files.write(dir.resolve("streaming-budget.md"), sb.toString.getBytes(StandardCharsets.UTF_8))
  }
}
