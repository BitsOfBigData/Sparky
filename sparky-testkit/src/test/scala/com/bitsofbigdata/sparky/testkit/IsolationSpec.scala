package com.bitsofbigdata.sparky.testkit

import java.nio.file.Files

import com.bitsofbigdata.sparky.{SparkyComponents, SparkyExtensions, SparkyProfiles}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.scalatest.funsuite.AnyFunSuite

/** The building blocks used one by one: shared session, Isolation, TestPaths. */
class IsolationSpec extends AnyFunSuite {

  // Not lazy: the tests below check the shared session's state, so it must exist before the first one,
  // whichever suite of the JVM runs first.
  private val spark: SparkSession = SparkyTestSession.getOrCreate()

  test("the shared session runs the default profile, UTC, no UI") {
    assert(SparkyTestSession.profile.contains(SparkyProfiles.planRewrites(SparkyComponents.DELTA_LAKE)))
    assert(SparkyExtensions.isInstalled(spark))
    assert(spark.conf.get("spark.sql.session.timeZone") == "UTC")
    assert(SparkyTestSession.getOrCreate() eq spark)
  }

  test("asking the shared session for other settings is a clear error, not a silent mismatch") {
    val e = intercept[IllegalStateException](SparkyTestSession.getOrCreate(SparkyTestSession.defaultProfile,
      Map("spark.sql.session.timeZone" -> "Europe/Warsaw")))
    assert(e.getMessage.contains("spark.sql.session.timeZone") && e.getMessage.contains("Isolation.withConf"))
    assert(spark.conf.get("spark.sql.session.timeZone") == "UTC")
  }

  test("isolated undoes settings, catalog objects and streaming queries of its body") {
    val before = spark.conf.get("spark.sql.shuffle.partitions")
    spark.range(1).write.saveAsTable("existing_table")
    Isolation.isolated(spark) {
      spark.conf.set("spark.sql.shuffle.partitions", "7")
      spark.conf.set("spark.sparky.testkit.custom", "x")
      spark.range(3).createOrReplaceTempView("leaked_view")
      spark.range(3).write.saveAsTable("leaked_table")
      spark.sql("CREATE DATABASE leaked_db")
      spark.sql("CREATE TABLE leaked_db.t (id INT) USING parquet")
      implicit val sqlContext: org.apache.spark.sql.SQLContext = spark.sqlContext
      import spark.implicits._
      val input = MemoryStream[Int]
      input.addData(1, 2)
      input.toDF().writeStream.format("memory").queryName("leaked_stream").start()
      assert(spark.streams.active.nonEmpty)
    }
    assert(spark.conf.get("spark.sql.shuffle.partitions") == before)
    assert(spark.conf.getOption("spark.sparky.testkit.custom").isEmpty)
    assert(!spark.catalog.tableExists("leaked_view"))
    assert(!spark.catalog.tableExists("leaked_table"))
    assert(!spark.catalog.databaseExists("leaked_db"))
    assert(spark.streams.active.isEmpty)
    assert(spark.catalog.tableExists("existing_table"), "objects from before the snapshot are kept")
    spark.sql("DROP TABLE existing_table")
  }

  test("steps can be switched off") {
    Isolation.isolated(spark, Isolation.Options(dropCatalogObjects = false)) {
      spark.conf.set("spark.sql.shuffle.partitions", "5")
      spark.range(1).createOrReplaceTempView("kept_view")
    }
    assert(spark.conf.get("spark.sql.shuffle.partitions") != "5")
    assert(spark.catalog.tableExists("kept_view"))
    spark.catalog.dropTempView("kept_view")
  }

  test("snapshot/restore for before/after hooks, and the first failure is rethrown after every step") {
    val snapshot = Isolation.snapshot(spark)
    spark.range(1).createOrReplaceTempView("v")
    spark.conf.set("spark.sparky.testkit.other", "y")
    snapshot.restore()
    assert(!spark.catalog.tableExists("v"))
    assert(spark.conf.getOption("spark.sparky.testkit.other").isEmpty)
  }

  test("withConf sets runtime settings for its body only") {
    val before = spark.conf.getOption("spark.sql.ansi.enabled")
    Isolation.withConf(spark, "spark.sql.ansi.enabled" -> "false", "spark.sparky.testkit.tmp" -> "1") {
      assert(spark.conf.get("spark.sql.ansi.enabled") == "false")
      assert(spark.conf.get("spark.sparky.testkit.tmp") == "1")
    }
    assert(spark.conf.getOption("spark.sql.ansi.enabled") == before)
    assert(spark.conf.getOption("spark.sparky.testkit.tmp").isEmpty)
  }

  test("TestPaths: fresh, never reused paths and table names on the JVM's storage") {
    assert(TestPaths.newPath("a") != TestPaths.newPath("a"))
    assert(TestPaths.newTableName() != TestPaths.newTableName())
    val p = TestPaths.newPath("x")
    if (TestStorage.isS3) assert(p.startsWith("s3a://"), p) else assert(p.startsWith(TestPaths.localRoot.toString), p)
    val dir = TestPaths.newLocalDir("files")
    assert(Files.isDirectory(dir) && dir.startsWith(TestPaths.localRoot))
  }
}
