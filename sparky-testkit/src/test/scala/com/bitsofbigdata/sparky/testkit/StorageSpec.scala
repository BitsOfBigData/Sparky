package com.bitsofbigdata.sparky.testkit

import com.bitsofbigdata.sparky.testkit.DataFrameAssertions._
import com.bitsofbigdata.sparky.testkit.DeltaTesting._
import com.bitsofbigdata.sparky.testkit.StreamingTesting._
import com.bitsofbigdata.sparky.testkit.TestPaths.newPath
import io.delta.tables.DeltaTable
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.scalatest.Canceled
import org.scalatest.funsuite.AnyFunSuite

/**
 * Delta and streaming on the JVM's storage: local by default, S3 (Garage via S3A) with
 * `-Dsparky.storage=s3` (`SPARKY_STORAGE=s3 sbt sparkyTestkit/test`; canceled without Docker).
 */
class StorageSpec extends AnyFunSuite {

  private lazy val spark: SparkSession = SparkyTestSession.getOrCreate()

  override def withFixture(test: NoArgTest) =
    if (TestStorage.isS3 && !TestStorage.dockerAvailable) Canceled("-Dsparky.storage=s3 needs Docker (Garage container)")
    else super.withFixture(test)

  test("newPath is on the configured storage") {
    val path = newPath("x")
    if (TestStorage.isS3) assert(path.startsWith("s3a://"), path) else assert(path.startsWith(TestPaths.localRoot.toString), path)
  }

  test("Delta write, append, MERGE and time travel") {
    import spark.implicits._
    val path = newPath("devices")
    Seq((1, "a"), (2, "b")).toDF("id", "v").write.format("delta").save(path)
    Seq((3, "c")).toDF("id", "v").write.format("delta").mode("append").save(path)
    DeltaTable.forPath(spark, path).as("t").merge(Seq((2, "b2"), (4, "d")).toDF("id", "v").as("s"), "t.id = s.id")
      .whenMatched().updateAll().whenNotMatched().insertAll().execute()
    assertRows(readDelta(spark, path))(Row(1, "a"), Row(2, "b2"), Row(3, "c"), Row(4, "d"))
    assert(deltaOperations(spark, path) == Seq("WRITE", "WRITE", "MERGE"))
    assertRows(spark.read.format("delta").option("versionAsOf", 0).load(path))(Row(1, "a"), Row(2, "b"))
  }

  test("streaming with source, sink and checkpoint: restarts continue exactly once") {
    import spark.implicits._
    val (src, out, cp) = (newPath("src"), newPath("out"), newPath("cp"))
    def run() = runAvailableNow(spark.readStream.format("delta").load(src), cp)(_.format("delta").option("path", out))
    Seq(1, 2).toDF("id").write.format("delta").save(src)
    run()
    Seq(3).toDF("id").write.format("delta").mode("append").save(src)
    run()
    run()
    assertRows(readDelta(spark, out))(Row(1), Row(2), Row(3))
  }

  test("foreachBatch MERGE into S3") {
    import spark.implicits._
    val (src, out) = (newPath("src"), newPath("out"))
    Seq((1, "a"), (2, "b")).toDF("id", "v").write.format("delta").save(src)
    Seq((1, "old")).toDF("id", "v").write.format("delta").save(out)
    runAvailableNow(spark.readStream.format("delta").load(src), newPath("checkpoint")) {
      _.foreachBatch { (batch: DataFrame, _: Long) =>
        io.delta.tables.DeltaTable.forPath(batch.sparkSession, out).as("t").merge(batch.as("s"), "t.id = s.id")
          .whenMatched().updateAll().whenNotMatched().insertAll().execute()
        ()
      }
    }
    assertRows(readDelta(spark, out))(Row(1, "a"), Row(2, "b"))
  }
}
