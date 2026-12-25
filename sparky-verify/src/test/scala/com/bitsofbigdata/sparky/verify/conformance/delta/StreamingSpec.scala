package com.bitsofbigdata.sparky.verify.conformance.delta

import java.nio.file.{Files, Path, Paths}

import com.bitsofbigdata.sparky.internal.JavaCompat._

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{DataStreamWriter, Trigger}

/**
 * Structured Streaming with Delta under stock and nano settings: exactly-once delivery across
 * restarts and crashes, idempotent `foreachBatch` MERGE, watermarked aggregation and streaming
 * deduplication. Sources are Delta tables (replayable, so restarts are real restarts); every run
 * uses `Trigger.AvailableNow`, so each `run` is deterministic.
 *
 * Crash model: a micro-batch commits to the sink first and to the checkpoint's `commits/` log
 * second. Deleting the newest `commits/<batchId>` file reproduces a crash between the two; on
 * restart Spark re-executes that batch, and the sink must not apply it twice.
 */
class StreamingSpec extends DeltaDualModeSuite {

  private def appendEvents(path: String, rows: (Int, String, Long)*): Unit = {
    val s = spark
    import s.implicits._
    rows.toDF("id", "k", "ts_s").withColumn("ts", timestamp_seconds(col("ts_s"))).drop("ts_s")
      .write.format("delta").mode("append").save(path)
  }

  private def source(path: String): DataFrame = spark.readStream.format("delta").load(path)

  /** Runs the query until all available data is processed. */
  private def run(df: DataFrame, checkpoint: String)(sink: DataStreamWriter[Row] => DataStreamWriter[Row]): Unit = {
    val q = sink(df.writeStream.option("checkpointLocation", checkpoint).trigger(Trigger.AvailableNow())).start()
    q.awaitTermination()
    q.exception.foreach(e => throw e)
  }

  private def toDelta(path: String)(w: DataStreamWriter[Row]) = w.format("delta").outputMode("append").option("path", path)

  /** Simulates a crash after the sink commit of the newest batch, before its checkpoint commit. */
  private def loseLastCheckpointCommit(checkpoint: String): Long = {
    val commits = Paths.get(checkpoint, "commits")
    val batches = Files.list(commits).iterator().asScala.map(_.getFileName.toString).filter(_.forall(_.isDigit)).map(_.toLong).toSeq
    val last = batches.max
    Files.delete(commits.resolve(last.toString))
    Files.deleteIfExists(commits.resolve(s".$last.crc"))
    last
  }

  private def ids(path: String): Seq[Int] = delta(path).select("id").collect().map(_.getInt(0)).toSeq.sorted

  private def stateDirs(checkpoint: String): Seq[Path] = {
    val state = Paths.get(checkpoint, "state", "0")
    if (!Files.exists(state)) Nil
    else Files.list(state).iterator().asScala.filter(p => p.getFileName.toString.forall(_.isDigit)).toSeq
  }

  // ---- exactly-once into a Delta sink

  dualTest("Delta source to Delta sink: a restart continues where the last run stopped") {
    val (src, out, cp) = (newPath("src"), newPath("out"), newPath("cp"))
    appendEvents(src, (1, "a", 0), (2, "b", 1), (3, "a", 2))
    run(source(src), cp)(toDelta(out))
    assert(ids(out) == Seq(1, 2, 3))
    appendEvents(src, (4, "b", 3), (5, "a", 4))
    run(source(src), cp)(toDelta(out))
    assert(ids(out) == Seq(1, 2, 3, 4, 5))
    run(source(src), cp)(toDelta(out)) // nothing new
    assert(ids(out) == Seq(1, 2, 3, 4, 5))
  }

  dualTest("crash between sink commit and checkpoint commit: the replayed batch is not written twice") {
    val (src, out, cp) = (newPath("src"), newPath("out"), newPath("cp"))
    appendEvents(src, (1, "a", 0), (2, "b", 1))
    run(source(src), cp)(toDelta(out))
    val versionBefore = deltaLog(out).update().version
    loseLastCheckpointCommit(cp)
    run(source(src), cp)(toDelta(out)) // re-executes the batch; DeltaSink skips it (txnAppId = query id)
    assert(ids(out) == Seq(1, 2))
    assert(deltaLog(out).update().version == versionBefore)
    appendEvents(src, (3, "a", 2))
    run(source(src), cp)(toDelta(out))
    assert(ids(out) == Seq(1, 2, 3))
  }

  dualTest("foreachBatch MERGE with txnAppId/txnVersion: a replayed batch is not applied twice") {
    val s = spark
    import s.implicits._
    val (src, out, cp) = (newPath("src"), newPath("out"), newPath("cp"))
    Seq(("a", 0L), ("b", 0L)).toDF("k", "n").write.format("delta").save(out)
    // a counting upsert is not idempotent by itself: a replay would be visible
    val upsert = (batch: DataFrame, batchId: Long) => {
      val session = batch.sparkSession
      session.conf.set("spark.databricks.delta.write.txnAppId", s"counter-$out")
      session.conf.set("spark.databricks.delta.write.txnVersion", batchId.toString)
      try {
        // the batch's own session (a clone per streaming query) carries the txn confs
        io.delta.tables.DeltaTable.forPath(session, out).as("t").merge(batch.groupBy("k").count().as("s"), "t.k = s.k")
          .whenMatched().updateExpr(Map("n" -> "t.n + s.count"))
          .whenNotMatched().insertExpr(Map("k" -> "s.k", "n" -> "s.count"))
          .execute()
      } finally {
        session.conf.unset("spark.databricks.delta.write.txnAppId")
        session.conf.unset("spark.databricks.delta.write.txnVersion")
      }
      ()
    }
    def counts = delta(out).collect().map(r => r.getString(0) -> r.getLong(1)).toMap
    appendEvents(src, (1, "a", 0), (2, "a", 1), (3, "c", 2))
    run(source(src), cp)(_.foreachBatch(upsert))
    assert(counts == Map("a" -> 2L, "b" -> 0L, "c" -> 1L))
    loseLastCheckpointCommit(cp)
    run(source(src), cp)(_.foreachBatch(upsert))
    assert(counts == Map("a" -> 2L, "b" -> 0L, "c" -> 1L))
    appendEvents(src, (4, "b", 3))
    run(source(src), cp)(_.foreachBatch(upsert))
    assert(counts == Map("a" -> 2L, "b" -> 1L, "c" -> 1L))
  }

  // ---- stateful operators

  dualTest("watermarked window counts are emitted once, after the watermark passes; late rows are dropped") {
    val (src, out, cp) = (newPath("src"), newPath("out"), newPath("cp"))
    def windows = source(src).withWatermark("ts", "10 seconds")
      .groupBy(window(col("ts"), "10 seconds"), col("k")).count()
      .select(unix_seconds(col("window.start")).as("start"), col("k"), col("count"))
    def emitted = delta(out).collect().map(r => (r.getLong(0), r.getString(1), r.getLong(2))).toSeq.sorted

    appendEvents(src, (1, "a", 1), (2, "a", 4), (3, "b", 12))
    run(windows, cp)(toDelta(out))
    assert(emitted.isEmpty) // watermark 2 s: no window is final yet

    appendEvents(src, (4, "a", 8), (5, "a", 25)) // 8 s still counts for [0, 10); watermark -> 15 s
    run(windows, cp)(toDelta(out))
    assert(emitted == Seq((0L, "a", 3L)))

    appendEvents(src, (6, "a", 3), (7, "b", 41)) // 3 s is late (dropped); watermark -> 31 s
    run(windows, cp)(toDelta(out))
    assert(emitted == Seq((0L, "a", 3L), (10L, "b", 1L), (20L, "a", 1L)))
  }

  dualTest("streaming deduplication keeps its state across restarts") {
    val (src, out, cp) = (newPath("src"), newPath("out"), newPath("cp"))
    def deduped = source(src).dropDuplicates("id").select("id", "k")
    appendEvents(src, (1, "a", 0), (1, "a", 0), (2, "b", 1))
    run(deduped, cp)(toDelta(out))
    appendEvents(src, (2, "b", 2), (3, "c", 3), (1, "a", 4))
    run(deduped, cp)(toDelta(out))
    assert(ids(out) == Seq(1, 2, 3))
  }

  // These checks specifically exercise Spark's default 200-way state layout.
  private def withDefaultShuffle[T](body: => T): T = {
    val key = "spark.sql.shuffle.partitions"
    val saved = spark.conf.get(key)
    spark.conf.unset(key)
    try body finally spark.conf.set(key, saved)
  }

  dualTest("state partitions: frozen into the checkpoint from spark.sql.shuffle.partitions") {
    val (src, out, cp) = (newPath("src"), newPath("out"), newPath("cp"))
    appendEvents(src, (1, "a", 0), (2, "b", 1))
    def start(): Unit =
      run(source(src).groupBy("k").count(), cp)(w => w.format("delta").outputMode("complete").option("path", out))
    if (isProfile) start() else withDefaultShuffle(start())
    // documented difference: 1 state partition under nano, 200 under stock
    assert(stateDirs(cp).size == (if (isProfile) 1 else 200))
  }

  // ---- checkpoints across settings (not dual: switches settings mid-test)

  test("a checkpoint created with stock settings resumes under nano settings (its 200 partitions kept)") {
    val (src, out, cp) = Seq("src", "out", "cp").map(n => workDir.resolve(s"cross-$n").toString) match {
      case Seq(a, b, c) => (a, b, c)
    }
    def counts = delta(out).collect().map(r => r.getString(0) -> r.getLong(1)).toMap
    def query = source(src).groupBy("k").count()
    def sink(w: DataStreamWriter[Row]) = w.format("delta").outputMode("complete").option("path", out)
    env.withMode(spark, com.bitsofbigdata.sparky.verify.conformance.Mode.Stock) {
      withDefaultShuffle {
        appendEvents(src, (1, "a", 0), (2, "b", 1))
        run(query, cp)(sink)
      }
    }
    env.withMode(spark, com.bitsofbigdata.sparky.verify.conformance.Mode.Profile) {
      appendEvents(src, (3, "a", 2))
      val (_, c) = stats.measure(run(query, cp)(sink))
      assert(counts == Map("a" -> 2L, "b" -> 1L))
      assert(stateDirs(cp).size == 200)
      assert(c.multiStageJobs >= 1, s"the checkpoint's 200-partition shuffle must stay: $c")
    }
  }
}
