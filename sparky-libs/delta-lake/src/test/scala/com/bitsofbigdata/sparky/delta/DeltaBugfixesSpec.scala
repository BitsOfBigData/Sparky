package com.bitsofbigdata.sparky.delta

import java.nio.file.Files

import com.bitsofbigdata.sparky.{SparkyComponents, SparkyProfiles, SparkySession}
import io.delta.tables.DeltaTable
import org.apache.spark.sql.Row
import org.apache.spark.sql.delta.sparky.InMemoryMergeCommand
import org.scalatest.funsuite.AnyFunSuite

class DeltaBugfixesSpec extends AnyFunSuite {

  private lazy val spark = SparkySession.builder()
    .profile(SparkyProfiles.patchedEngine(SparkyComponents.DELTA_LAKE))
    .appName("delta-bugfixes")
    .getOrCreate()

  private def tempDir(prefix: String): java.nio.file.Path = {
    val p = Files.createTempDirectory(prefix)
    Runtime.getRuntime.addShutdownHook(new Thread(() => deleteRecursively(p)))
    p
  }

  private def deleteRecursively(p: java.nio.file.Path): Unit =
    if (Files.exists(p)) {
      val s = Files.walk(p)
      try s.sorted(java.util.Comparator.reverseOrder()).forEach(f => Files.deleteIfExists(f))
      finally s.close()
    }

  test("unpartitioned DELETE WHERE false / 1 = 0 deletes 0 rows and keeps the table intact") {
    import spark.implicits._
    val dir = tempDir("delta-del-false-")
    val path = dir.toString
    Seq((1, "a"), (2, "b")).toDF("id", "v").write.format("delta").save(path)

    val beforeRuns = InMemoryMergeCommand.runs.get()
    DeltaTable.forPath(spark, path).delete("false")
    DeltaTable.forPath(spark, path).delete("1 = 0")
    assert(InMemoryMergeCommand.runs.get() >= beforeRuns + 2)

    val rows = spark.read.format("delta").load(path).orderBy("id").collect().toSeq
    assert(rows == Seq(Row(1, "a"), Row(2, "b")))
  }

  test("deleting and recreating a Delta table at the same path does not corrupt DriverTableState cache") {
    import spark.implicits._
    val dir = tempDir("delta-recreate-")
    val path = dir.toString

    Seq((1, "old1")).toDF("id", "v").write.format("delta").save(path)
    Seq((2, "old2")).toDF("id", "v").write.format("delta").mode("append").save(path)
    assert(spark.read.format("delta").load(path).count() == 2)

    deleteRecursively(dir)
    Seq((10, "new1")).toDF("id", "v").write.format("delta").save(path)
    Seq((20, "new2")).toDF("id", "v").write.format("delta").mode("append").save(path)
    Seq((30, "new3")).toDF("id", "v").write.format("delta").mode("append").save(path)

    val rows = spark.read.format("delta").load(path).orderBy("id").collect().toSeq
    assert(rows == Seq(Row(10, "new1"), Row(20, "new2"), Row(30, "new3")))
  }

  test("in-memory DML handles partition values with spaces and special URI characters") {
    import spark.implicits._
    val dir = tempDir("delta-spaces-")
    val path = dir.toString
    Seq(("New York", 1, "a"), ("San Jose", 2, "b")).toDF("city", "id", "v")
      .write.format("delta").partitionBy("city").save(path)

    val dt = DeltaTable.forPath(spark, path)
    dt.updateExpr("city = 'New York' AND id = 1", Map("v" -> "'updated'"))
    dt.as("t")
      .merge(Seq(("New York", 1, "merged"), ("New York", 3, "inserted")).toDF("city", "id", "v").as("s"),
        "t.city = s.city AND t.id = s.id")
      .whenMatched().updateAll()
      .whenNotMatched().insertAll()
      .execute()
    dt.delete("city = 'San Jose' AND id = 2")

    val rows = spark.read.format("delta").load(path).orderBy("id").collect().toSeq
    assert(rows == Seq(Row("New York", 1, "merged"), Row("New York", 3, "inserted")))
  }

  test("in-memory DML handles column names containing dots") {
    import spark.implicits._
    val dir = tempDir("delta-dot-col-")
    val path = dir.toString
    Seq((1, "a"), (2, "b")).toDF("user.id", "v").write.format("delta").save(path)

    val dt = DeltaTable.forPath(spark, path)
    dt.updateExpr("`user.id` = 1", Map("v" -> "'a2'"))
    dt.delete("`user.id` = 2")

    val rows = spark.read.format("delta").load(path).collect().toSeq
    assert(rows == Seq(Row(1, "a2")))
  }

  test("in-memory MERGE with WHEN NOT MATCHED BY SOURCE only touches files with matching rows") {
    import spark.implicits._
    val dir = tempDir("delta-nmbs-")
    val path = dir.toString
    Seq((1, "keep")).toDF("id", "v").write.format("delta").save(path)
    Seq((2, "stale")).toDF("id", "v").write.format("delta").mode("append").save(path)

    DeltaTable.forPath(spark, path).as("t")
      .merge(Seq((1, "keep")).toDF("id", "v").as("s"), "t.id = s.id")
      .whenNotMatchedBySource("t.v = 'stale'").delete()
      .execute()

    val rows = spark.read.format("delta").load(path).collect().toSeq
    assert(rows == Seq(Row(1, "keep")))
    val metrics = DeltaTable.forPath(spark, path).history(1).select("operationMetrics").head().getMap[String, String](0)
    assert(metrics("numTargetFilesRemoved") == "1")
  }
}
