package com.bitsofbigdata.sparky.verify.conformance.delta

import java.util.concurrent.{Callable, ConcurrentLinkedQueue, Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import com.bitsofbigdata.sparky.internal.JavaCompat._

import io.delta.exceptions.{ConcurrentAppendException, ConcurrentDeleteReadException, DeltaConcurrentModificationException, MetadataChangedException}
import org.apache.spark.sql.delta.DeltaOperations
import org.apache.spark.sql.functions._

/**
 * ACID guarantees under stock and nano settings: conflict detection (staged deterministically
 * with Delta's own transaction API), concurrent writers from several threads, snapshot
 * isolation for readers, atomic failure, and idempotent writes (`txnAppId` / `txnVersion`).
 */
class DeltaAcidSpec extends DeltaDualModeSuite {

  private def ints(path: String): Seq[Int] = delta(path).select("id").collect().map(_.getInt(0)).toSeq.sorted

  private def write(path: String, ids: Seq[Int], mode: String = "append"): Unit = {
    val s = spark
    import s.implicits._
    ids.map(i => (i, s"v$i")).toDF("id", "v").write.format("delta").mode(mode).save(path)
  }

  // ---- conflict detection (one transaction interleaved with a concurrent winner)

  dualTest("a concurrent delete of files a transaction read fails its commit (ConcurrentDeleteReadException)") {
    val path = newPath()
    write(path, 1 to 10, "overwrite")
    val txn = deltaLog(path).startTransaction()
    val read = txn.filterFiles()
    table(path).delete() // the winner commits first; removes every file, adds none
    intercept[ConcurrentDeleteReadException](txn.commit(read.map(_.remove), DeltaOperations.ManualUpdate))
    assert(ints(path).isEmpty)
  }

  dualTest("a concurrent append into data a transaction read fails its commit (ConcurrentAppendException)") {
    val path = newPath()
    write(path, 1 to 10, "overwrite")
    val txn = deltaLog(path).startTransaction()
    val read = txn.filterFiles()
    txn.readWholeTable()
    write(path, Seq(11))
    intercept[ConcurrentAppendException](txn.commit(read.take(1).map(_.remove), DeltaOperations.ManualUpdate))
    assert(ints(path) == (1 to 11))
  }

  dualTest("a concurrent schema change fails the commit (MetadataChangedException)") {
    val path = newPath()
    write(path, 1 to 3, "overwrite")
    val txn = deltaLog(path).startTransaction()
    val read = txn.filterFiles()
    spark.sql(s"ALTER TABLE delta.`$path` ADD COLUMNS (extra STRING)")
    intercept[MetadataChangedException](txn.commit(read.map(_.remove), DeltaOperations.ManualUpdate))
    assert(ints(path) == (1 to 3))
  }

  dualTest("a transaction that read nothing commits after a concurrent append") {
    val path = newPath()
    write(path, 1 to 3, "overwrite")
    val txn = deltaLog(path).startTransaction()
    write(path, Seq(4))
    assert(txn.commit(Nil, DeltaOperations.ManualUpdate) == 2L)
    assert(ints(path) == (1 to 4))
  }

  // ---- real concurrency

  private def inThreads[T](threads: Int)(body: Int => T): Seq[T] = {
    val pool = Executors.newFixedThreadPool(threads)
    try {
      val futures = (0 until threads).map(t => pool.submit(new Callable[T] { def call(): T = body(t) }))
      futures.map(_.get(5, TimeUnit.MINUTES))
    } finally pool.shutdownNow()
  }

  dualTest("no lost updates: concurrent read-modify-write UPDATEs with retries") {
    val s = spark
    import s.implicits._
    val path = newPath()
    Seq((0, 0L)).toDF("id", "counter").write.format("delta").save(path)
    val retries = new AtomicInteger()
    inThreads(4) { _ =>
      (1 to 5).foreach { _ =>
        var done = false
        while (!done) {
          try { table(path).update(col("id") === 0, Map("counter" -> (col("counter") + 1))); done = true }
          catch { case _: DeltaConcurrentModificationException => retries.incrementAndGet() }
        }
      }
    }
    assert(delta(path).select("counter").collect().head.getLong(0) == 20L)
    assert(operations(path).count(_ == "UPDATE") == 20)
    info(s"${mode.name}: $retries conflicts retried")
  }

  dualTest("concurrent blind appends all land, in contiguous versions") {
    val path = newPath()
    write(path, Seq(0), "overwrite")
    inThreads(4)(t => (0 until 5).foreach(b => write(path, (1 to 10).map(i => 1000 * (t + 1) + 10 * b + i))))
    assert(delta(path).count() == 201)
    assert(ints(path).distinct.size == 201)
    val versions = table(path).history().select("version").collect().map(_.getLong(0)).toSeq.sorted
    assert(versions == (0L to 20L))
  }

  dualTest("readers see whole commits only (snapshot isolation)") {
    val path = newPath()
    write(path, 1 to 10, "overwrite")
    val writing = new AtomicBoolean(true)
    val counts = new ConcurrentLinkedQueue[Long]()
    inThreads(2) {
      case 0 =>
        try { (1 to 8).foreach(b => write(path, (1 to 10).map(i => b * 100 + i))) }
        finally writing.set(false)
      case _ =>
        while (writing.get()) counts.add(delta(path).count())
    }
    assert(counts.asScala.forall(_ % 10 == 0), counts.asScala.toSeq)
    assert(delta(path).count() == 90)
  }

  dualTest("a failing write leaves no trace (atomicity)") {
    val path = newPath()
    write(path, 1 to 5, "overwrite")
    val boom = udf((i: Int) => if (i == 13) throw new IllegalStateException("boom") else i)
    intercept[Exception] {
      spark.range(10, 20).select(boom(col("id").cast("int")).as("id"), lit("x").as("v"))
        .write.format("delta").mode("append").save(path)
    }
    assert(deltaLog(path).update().version == 0L)
    assert(ints(path) == (1 to 5))
  }

  // ---- idempotency

  dualTest("idempotent writes: txnAppId/txnVersion skip replays and stale versions") {
    val s = spark
    import s.implicits._
    val path = newPath()
    write(path, Seq(0), "overwrite")
    def batch(version: Long, ids: Int*): Unit =
      ids.map(i => (i, s"v$i")).toDF("id", "v").write.format("delta").mode("append")
        .option("txnAppId", "job-1").option("txnVersion", version).save(path)
    batch(1, 1, 2)
    batch(1, 1, 2)    // replay: skipped
    batch(0, 99)      // older version: skipped
    batch(2, 3)
    assert(ints(path) == Seq(0, 1, 2, 3))
    assert(deltaLog(path).update().transactions.get("job-1").contains(2L))
  }

  dualTest("idempotent MERGE through the session's txnAppId/txnVersion") {
    val s = spark
    import s.implicits._
    val path = newPath()
    Seq((1, 0L)).toDF("id", "n").write.format("delta").save(path)
    def increment(version: Long): Unit = {
      spark.conf.set("spark.databricks.delta.write.txnAppId", "stream-1")
      spark.conf.set("spark.databricks.delta.write.txnVersion", version.toString)
      try {
        table(path).as("t").merge(Seq((1, 1L)).toDF("id", "n").as("s"), "t.id = s.id")
          .whenMatched().updateExpr(Map("n" -> "t.n + s.n")).execute()
      } finally {
        spark.conf.unset("spark.databricks.delta.write.txnAppId")
        spark.conf.unset("spark.databricks.delta.write.txnVersion")
      }
    }
    increment(5)
    increment(5) // replayed micro-batch: skipped
    increment(6)
    assert(delta(path).select("n").collect().head.getLong(0) == 2L)
  }
}
