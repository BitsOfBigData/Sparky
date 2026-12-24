package com.bitsofbigdata.sparky.delta

import java.nio.file.Files
import java.util.concurrent.{Callable, Executors}

import com.bitsofbigdata.sparky.{SparkyComponents, SparkyProfiles, SparkySession}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.sparky.DriverTxnWrite
import org.scalatest.funsuite.AnyFunSuite

/** Idempotent appends of `patchedEngine` write and skip the same batches as Delta's own check. */
class DriverTxnWriteSpec extends AnyFunSuite {
  private lazy val spark: SparkSession =
    SparkySession.builder().profile(SparkyProfiles.patchedEngine(SparkyComponents.DELTA_LAKE)).getOrCreate()

  private def dir() = Files.createTempDirectory("sparky-txn").resolve("t").toString

  private def write(path: String, app: String, version: Long, value: Int, s: SparkSession = spark): Unit =
    s.range(1).selectExpr(s"$value as v").write.format("delta").mode("append")
      .option("txnAppId", app).option("txnVersion", version).save(path)

  private def values(path: String): Seq[Int] = {
    DeltaLog.clearCache()
    spark.read.format("delta").load(path).collect().map(_.getInt(0)).sorted.toSeq
  }

  private def delta(): SparkSession = {
    val s = spark.newSession()
    s.conf.set(DriverTxnWrite.Enabled, "false")
    s
  }

  test("replayed and older batches are skipped; new ones and other applications are written") {
    val p = dir()
    val before = DriverTxnWrite.answered.get()
    write(p, "a", 0, 1); write(p, "a", 1, 2); write(p, "a", 1, 99); write(p, "a", 0, 99); write(p, "b", 0, 3)
    write(p, "a", 5, 4); write(p, "a", 4, 99)
    assert(DriverTxnWrite.answered.get() - before == 4, "the new batches were answered on the driver")
    assert(values(p) == Seq(1, 2, 3, 4))
    write(p, "a", 5, 99) // as after a restart: Delta's cache is empty
    assert(values(p) == Seq(1, 2, 3, 4))
  }

  test("after a checkpoint, and mixed with Delta's own check, the same batches are written") {
    val p = dir()
    write(p, "a", 0, 1); write(p, "a", 1, 2)
    val log = DeltaLog.forTable(spark, p)
    log.checkpoint(log.update())
    DeltaLog.clearCache()
    write(p, "a", 1, 99); write(p, "a", 2, 3)
    val before = DriverTxnWrite.answered.get()
    write(p, "a", 2, 99, delta()); write(p, "a", 3, 4, delta())
    assert(DriverTxnWrite.answered.get() == before, "the switch turns it off")
    write(p, "a", 3, 99)
    assert(values(p) == Seq(1, 2, 3, 4))
  }

  test("concurrent writers of the same batch write it once") {
    val pool = Executors.newFixedThreadPool(4)
    try for (round <- 1 to 5) {
      val p = dir()
      write(p, "seed", 0, 0)
      val done = (1 to 4).map(i => pool.submit(new Callable[Boolean] {
        def call(): Boolean = try { write(p, "a", 7, i, spark.newSession()); true }
        catch { case e: Exception if e.getClass.getName.contains("Concurrent") => false }
      })).map(_.get())
      assert(done.exists(identity))
      assert(values(p).size == 2, s"round $round")
    } finally pool.shutdown()
  }

  test("modes, partitions and schema changes give the same commits as Delta's own check") {
    def run(s: SparkSession) = {
      val p = dir()
      def w(version: Long, mode: String, cols: String, o: (String, String)*) =
        s.range(4).selectExpr(cols.split(";").toSeq: _*).write.format("delta").mode(mode).partitionBy("part")
          .option("txnAppId", "a").option("txnVersion", version).options(o.toMap).save(p)
      w(0, "append", "id;id % 2 as part")
      w(1, "append", "id;id % 2 as part;'x' as extra", "mergeSchema" -> "true")
      w(2, "overwrite", "id + 10 as id;id % 2 as part;'y' as extra", "replaceWhere" -> "part >= 0")
      w(2, "overwrite", "id + 99 as id;id % 2 as part;'z' as extra")
      intercept[org.apache.spark.sql.AnalysisException](w(3, "append", "id;id % 2 as part;id as unknown"))
      intercept[org.apache.spark.sql.AnalysisException](w(4, "errorifexists", "id;id % 2 as part"))
      val t = io.delta.tables.DeltaTable.forPath(s, p)
      (t.toDF.orderBy("id").collect().toSeq, t.toDF.schema,
        t.history().select("version", "operation", "operationParameters").orderBy("version").collect().toSeq)
    }
    assert(run(spark) == run(delta()))
  }

  test("direct streams give the same commits as Delta's sink: appends, replay, new columns, casts, complete mode, same table") {
    def run(s: SparkSession) = {
      val (src, out, cp) = (dir(), dir(), dir())
      def add(cols: String*): Unit =
        s.range(3).selectExpr(cols: _*).write.format("delta").mode("append").option("mergeSchema", "true").save(src)
      def stream(target: String, checkpoint: String, mode: String, o: (String, String)*)(f: org.apache.spark.sql.DataFrame => org.apache.spark.sql.DataFrame): Unit = {
        val q = f(s.readStream.format("delta").option("ignoreChanges", "true").load(src)).writeStream.format("delta")
          .outputMode(mode).options(o.toMap).option("checkpointLocation", checkpoint)
          .trigger(org.apache.spark.sql.streaming.Trigger.AvailableNow()).start(target)
        try q.processAllAvailable() finally q.stop()
      }
      val before = DriverTxnWrite.answered.get()
      add("id", "cast(id as int) n"); stream(out, cp, "append")(identity)
      add("id + 10 as id", "cast(id as int) n"); stream(out, cp, "append")(identity)
      add("id + 20 as id", "cast(id as int) n"); stream(out, cp, "append")(identity)
      val plain = DriverTxnWrite.answered.get() - before
      // crash after Delta's commit, before the checkpoint's: the batch is replayed
      val commits = java.nio.file.Paths.get(cp, "commits")
      val last = Files.list(commits).toArray.map(_.toString).filter(_.matches(".*/\\d+")).maxBy(_.split('/').last.toInt)
      Files.delete(java.nio.file.Paths.get(last))
      Files.deleteIfExists(commits.resolve("." + last.split('/').last + ".crc"))
      stream(out, cp, "append")(identity)
      // Delta 4 casts the batch to the table's type, Delta 3.3 fails the stream; either way both sinks must agree
      add("id + 30 as id", "cast(id as int) n")
      val cast = scala.util.Try(stream(out, cp, "append")(_.withColumn("n", org.apache.spark.sql.functions.expr("cast(n as bigint)"))))
        .failed.toOption.map(e => (e.getCause.getClass.getName, e.getCause.getMessage))
      add("id + 40 as id", "cast(id as int) n")
      stream(out, cp, "append", "mergeSchema" -> "true")(_.withColumn("extra", org.apache.spark.sql.functions.lit("x")))
      val (total, totalCp) = (dir(), dir())
      stream(total, totalCp, "complete")(_.groupBy("n").count())
      add("id + 50 as id", "cast(id as int) n"); stream(total, totalCp, "complete")(_.groupBy("n").count())
      // a stream that reads the table it writes to
      val self = dir()
      s.range(3).write.format("delta").save(self)
      val q = s.readStream.format("delta").load(self).selectExpr("id + 100 as id").writeStream.format("delta")
        .option("checkpointLocation", dir()).trigger(org.apache.spark.sql.streaming.Trigger.AvailableNow()).start(self)
      q.awaitTermination()
      def result(p: String, key: String) = {
        val t = io.delta.tables.DeltaTable.forPath(s, p)
        (t.toDF.orderBy(key).collect().toSeq, t.toDF.schema,
          t.history().selectExpr("version", "operation", "map_filter(operationParameters, (k, v) -> k != 'queryId')", "readVersion", "isBlindAppend",
            "map_filter(operationMetrics, (k, v) -> k not like '%Bytes%')").orderBy("version").collect().toSeq)
      }
      (plain, (cast, result(out, "id"), result(total, "n"), result(self, "id")))
    }
    val (fast, mine) = run(spark)
    val (none, stock) = run(delta())
    assert(mine == stock)
    assert(mine._1.isEmpty || org.apache.spark.SPARK_VERSION.startsWith("3."), "Delta 4 casts")
    assert(fast == 2 && none == 0, "batches after the first are answered on the driver")
  }
}
