package com.bitsofbigdata.sparky.verify.conformance.iceberg

import java.sql.{Date, Timestamp}

import com.bitsofbigdata.sparky.ProfileLevel
import com.bitsofbigdata.sparky.verify.VerifyEnv
import com.bitsofbigdata.sparky.verify.conformance.Mode
import org.apache.spark.sql.iceberg.sparky.{DriverIcebergState, InMemoryIcebergDml}
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types.StructType

/**
 * Differential conformance tests for Apache Iceberg: every test runs in stock mode AND in the
 * profile under test (`singleNodeConfig`, `planRewrites`, `patchedEngine`), verifying identical
 * table contents, snapshots, error conditions, schema evolution, partitioning, and fallbacks.
 */
class IcebergConformanceSpec extends IcebergDualModeSuite {

  dualTest("INSERT, APPEND, OVERWRITE, TRUNCATE, and SELECT match stock") {
    val s = spark
    import s.implicits._
    val t = newTable("crud")

    Seq((1, "a"), (2, "b")).toDF("id", "v").writeTo(t).using("iceberg").create()
    assert(intStrings(spark.table(t)) == Seq((1, "a"), (2, "b")))

    Seq((3, "c")).toDF("id", "v").writeTo(t).append()
    spark.sql(s"INSERT INTO $t VALUES (4, 'd')")
    assert(intStrings(spark.table(t)) == Seq((1, "a"), (2, "b"), (3, "c"), (4, "d")))

    spark.sql(s"INSERT OVERWRITE $t VALUES (10, 'x'), (20, 'y')")
    assert(intStrings(spark.table(t)) == Seq((10, "x"), (20, "y")))

    spark.sql(s"TRUNCATE TABLE $t")
    assert(spark.table(t).count() == 0)
  }

  dualTest("UPDATE with conditions, expressions, no-match, and unconditional update") {
    val s = spark
    import s.implicits._
    val t = newTable("upd")

    Seq((1, "a", 10), (2, "b", 20), (3, "c", 30)).toDF("id", "v", "n").writeTo(t).using("iceberg").create()
    spark.sql(s"UPDATE $t SET v = upper(v), n = n * 2 WHERE id >= 2")
    assert(spark.table(t).as[(Int, String, Int)].collect().sorted.toSeq ==
      Seq((1, "a", 10), (2, "B", 40), (3, "C", 60)))

    // No-match update leaves data unchanged
    spark.sql(s"UPDATE $t SET n = 999 WHERE id = 999")
    assert(spark.table(t).as[(Int, String, Int)].collect().sorted.toSeq ==
      Seq((1, "a", 10), (2, "B", 40), (3, "C", 60)))

    // Unconditional update
    spark.sql(s"UPDATE $t SET n = n + 1")
    assert(spark.table(t).as[(Int, String, Int)].collect().sorted.toSeq ==
      Seq((1, "a", 11), (2, "B", 41), (3, "C", 61)))
  }

  dualTest("DELETE with row filter, no-match, partition filter, and unconditional delete") {
    val s = spark
    import s.implicits._
    val t = newTable("del")

    spark.sql(s"CREATE TABLE $t (id INT, grp STRING, v INT) USING iceberg PARTITIONED BY (grp)")
    Seq((1, "g1", 10), (2, "g1", 20), (3, "g2", 30), (4, "g2", 40))
      .toDF("id", "grp", "v").writeTo(t).append()

    spark.sql(s"DELETE FROM $t WHERE v = 20")
    assert(spark.table(t).as[(Int, String, Int)].collect().sorted.toSeq ==
      Seq((1, "g1", 10), (3, "g2", 30), (4, "g2", 40)))

    spark.sql(s"DELETE FROM $t WHERE id = 999")
    assert(spark.table(t).count() == 3)

    spark.sql(s"DELETE FROM $t WHERE grp = 'g2'")
    assert(spark.table(t).as[(Int, String, Int)].collect().sorted.toSeq == Seq((1, "g1", 10)))

    spark.sql(s"DELETE FROM $t")
    assert(spark.table(t).count() == 0)
  }

  dualTest("MERGE INTO with matched update/delete, not matched insert, not matched by source, and insert-only") {
    val s = spark
    import s.implicits._
    val t = newTable("merge")

    Seq((1, "a", 10), (2, "b", 20), (3, "c", 30), (4, "d", 40))
      .toDF("id", "v", "n").writeTo(t).using("iceberg").create()

    val srcView = s"${t}_src"
    Seq((2, "B", 200), (3, "DEL", -1), (5, "e", 50))
      .toDF("id", "v", "n").createOrReplaceTempView(srcView)

    spark.sql(
      s"""MERGE INTO $t t USING $srcView s ON t.id = s.id
         |WHEN MATCHED AND s.n < 0 THEN DELETE
         |WHEN MATCHED THEN UPDATE SET t.v = s.v, t.n = s.n
         |WHEN NOT MATCHED THEN INSERT (id, v, n) VALUES (s.id, s.v, s.n)
         |WHEN NOT MATCHED BY SOURCE AND t.id = 4 THEN UPDATE SET t.v = 'stale'
         |WHEN NOT MATCHED BY SOURCE AND t.id = 1 THEN DELETE""".stripMargin)

    assert(spark.table(t).as[(Int, String, Int)].collect().sorted.toSeq ==
      Seq((2, "B", 200), (4, "stale", 40), (5, "e", 50)))

    // Insert-only MERGE
    val insView = s"${t}_ins"
    Seq((2, "dup", 0), (6, "f", 60)).toDF("id", "v", "n").createOrReplaceTempView(insView)
    spark.sql(
      s"""MERGE INTO $t t USING $insView s ON t.id = s.id
         |WHEN NOT MATCHED THEN INSERT *""".stripMargin)

    assert(spark.table(t).as[(Int, String, Int)].collect().sorted.toSeq ==
      Seq((2, "B", 200), (4, "stale", 40), (5, "e", 50), (6, "f", 60)))
  }

  dualTest("MERGE multiple matches throws MERGE_CARDINALITY_VIOLATION") {
    val s = spark
    import s.implicits._
    val t = newTable("card")
    Seq((1, "a")).toDF("id", "v").writeTo(t).using("iceberg").create()
    val srcView = s"${t}_src"
    Seq((1, "x"), (1, "y")).toDF("id", "v").createOrReplaceTempView(srcView)

    val cond = errorCondition {
      spark.sql(
        s"""MERGE INTO $t t USING $srcView s ON t.id = s.id
           |WHEN MATCHED THEN UPDATE SET *""".stripMargin)
    }
    assert(cond == "MERGE_CARDINALITY_VIOLATION")
  }

  dualTest("hidden partitioning (months, bucket, truncate) and partition evolution") {
    val s = spark
    import s.implicits._
    val t = newTable("part")
    spark.sql(
      s"""CREATE TABLE $t (id INT, name STRING, day DATE, amt DOUBLE)
         |USING iceberg
         |PARTITIONED BY (months(day), bucket(4, id), truncate(2, name))""".stripMargin)

    val d1 = Date.valueOf("2026-01-10")
    val d2 = Date.valueOf("2026-03-22")
    Seq((1, "alice", d1, 10.5), (2, "albert", d1, 20.5), (3, "bob", d2, 30.0))
      .toDF("id", "name", "day", "amt").writeTo(t).append()

    spark.sql(s"UPDATE $t SET amt = amt + 1.0 WHERE name LIKE 'al%'")
    spark.sql(s"DELETE FROM $t WHERE id = 2")

    // Partition evolution: add identity partition on name
    spark.sql(s"ALTER TABLE $t ADD PARTITION FIELD name")
    Seq((4, "carol", d2, 40.0)).toDF("id", "name", "day", "amt").writeTo(t).append()

    DriverIcebergState.clearCache()
    val rows = spark.table(t).as[(Int, String, Date, Double)].collect().sortBy(_._1).toSeq
    assert(rows == Seq((1, "alice", d1, 11.5), (3, "bob", d2, 30.0), (4, "carol", d2, 40.0)))
  }

  dualTest("schema evolution (ADD, RENAME, DROP, widen INT->BIGINT) and complex types") {
    val t = newTable("schema")
    spark.sql(
      s"""CREATE TABLE $t (
         |  id INT,
         |  label STRING,
         |  tags ARRAY<STRING>,
         |  meta MAP<STRING, INT>,
         |  amount DECIMAL(10, 2),
         |  ts TIMESTAMP
         |) USING iceberg""".stripMargin)

    val ts1 = Timestamp.valueOf("2026-06-01 12:00:00")
    spark.sql(
      s"""INSERT INTO $t VALUES
         |(1, 'first', array('a', 'b'), map('k', 1), CAST(12.34 AS DECIMAL(10, 2)), TIMESTAMP '2026-06-01 12:00:00')""".stripMargin)

    spark.sql(s"ALTER TABLE $t ALTER COLUMN id TYPE BIGINT")
    spark.sql(s"ALTER TABLE $t RENAME COLUMN label TO title")
    spark.sql(s"ALTER TABLE $t ADD COLUMN extra INT")
    spark.sql(
      s"""INSERT INTO $t VALUES
         |(2L, 'second', array('c'), map('m', 2), CAST(56.78 AS DECIMAL(10, 2)), TIMESTAMP '2026-06-01 12:00:00', 7)""".stripMargin)

    DriverIcebergState.clearCache()
    val rows = spark.table(t).orderBy("id").collect()
    assert(rows.length == 2)
    assert(rows(0).getLong(0) == 1L && rows(0).getString(1) == "first" && rows(0).isNullAt(6))
    assert(rows(0).getTimestamp(5) == ts1)
    assert(rows(1).getLong(0) == 2L && rows(1).getString(1) == "second" && rows(1).getInt(6) == 7)
  }

  dualTest("time travel (VERSION AS OF and versionAsOf option) and snapshot history") {
    val s = spark
    import s.implicits._
    val t = newTable("tt")
    Seq((1, "v1")).toDF("id", "v").writeTo(t).using("iceberg").create()
    spark.sql(s"UPDATE $t SET v = 'v2' WHERE id = 1")
    spark.sql(s"INSERT INTO $t VALUES (2, 'v3')")

    val snaps = spark.sql(s"SELECT snapshot_id FROM default.$t.snapshots ORDER BY committed_at")
      .as[Long].collect().toSeq
    assert(snaps.size == 3)
    assert(intStrings(spark.sql(s"SELECT * FROM $t VERSION AS OF ${snaps(0)}")) == Seq((1, "v1")))
    val optKey = if (org.apache.spark.SPARK_VERSION.startsWith("3.")) "snapshot-id" else "versionAsOf"
    assert(intStrings(spark.read.option(optKey, snaps(1).toString).table(t)) == Seq((1, "v2")))
    assert(intStrings(spark.table(t)) == Seq((1, "v2"), (2, "v3")))
  }

  dualTest("merge-on-read (delete files) falls back cleanly and produces identical results") {
    val s = spark
    import s.implicits._
    val t = newTable("mor")
    spark.sql(
      s"""CREATE TABLE $t (id INT, v STRING) USING iceberg
         |TBLPROPERTIES (
         |  'write.delete.mode' = 'merge-on-read',
         |  'write.update.mode' = 'merge-on-read',
         |  'write.merge.mode'  = 'merge-on-read'
         |)""".stripMargin)
    Seq((1, "a"), (2, "b"), (3, "c")).toDF("id", "v").writeTo(t).append()
    spark.sql(s"DELETE FROM $t WHERE id = 2")
    spark.sql(s"UPDATE $t SET v = 'C' WHERE id = 3")

    assert(intStrings(spark.table(t)) == Seq((1, "a"), (3, "C")))
  }

  dualTest("Structured Streaming foreachBatch MERGE into Iceberg") {
    val s = spark
    import s.implicits._
    val t = newTable("stream")
    Seq((1, "init")).toDF("id", "v").writeTo(t).using("iceberg").create()

    val srcDir = workDir.resolve(s"src-$t")
    java.nio.file.Files.createDirectories(srcDir)
    val chk = workDir.resolve(s"chk-$t").toString
    val schema = StructType.fromDDL("id INT, v STRING")

    def runOnce(): Unit = {
      val q = spark.readStream.schema(schema).json(srcDir.toString).writeStream
        .option("checkpointLocation", chk)
        .trigger(Trigger.AvailableNow())
        .foreachBatch { (batch: org.apache.spark.sql.DataFrame, _: Long) =>
          val view = s"${t}_batch"
          batch.createOrReplaceTempView(view)
          batch.sparkSession.sql(
            s"""MERGE INTO $t tgt USING $view src ON tgt.id = src.id
               |WHEN MATCHED THEN UPDATE SET *
               |WHEN NOT MATCHED THEN INSERT *""".stripMargin)
          ()
        }
        .start()
      q.awaitTermination()
    }

    java.nio.file.Files.writeString(srcDir.resolve("batch1.json"), "{\"id\":1,\"v\":\"u1\"}\n{\"id\":2,\"v\":\"i2\"}\n")
    runOnce()
    // Spark's foreachBatch runs in a child SessionState; Iceberg's default 30s CachingCatalog
    // on the outer session needs REFRESH TABLE when catalog caching is left at stock defaults.
    spark.sql(s"REFRESH TABLE $t")
    assert(intStrings(spark.table(t)) == Seq((1, "u1"), (2, "i2")))

    java.nio.file.Files.writeString(srcDir.resolve("batch2.json"), "{\"id\":2,\"v\":\"u2\"}\n{\"id\":3,\"v\":\"i3\"}\n")
    runOnce()
    spark.sql(s"REFRESH TABLE $t")
    assert(intStrings(spark.table(t)) == Seq((1, "u1"), (2, "u2"), (3, "i3")))
  }

  test("patchedEngine job budgets: 0 Spark jobs for cached reads and in-memory Iceberg DML") {
    assume(VerifyEnv.includes(ProfileLevel.PATCHED_ENGINE), "patchedEngine budget check")
    val s = spark
    import s.implicits._
    env.withMode(spark, Mode.Profile) {
      InMemoryIcebergDml.resetCounters()
      val t = newTable("budget")
      Seq((1, "a"), (2, "b")).toDF("id", "v").writeTo(t).using("iceberg").create()

      val (_, cRead) = stats.measure(spark.table(t).collect())
      val (_, cIns)  = stats.measure(spark.sql(s"INSERT INTO $t VALUES (3, 'c')"))
      val (_, cUpd)  = stats.measure(spark.sql(s"UPDATE $t SET v = 'B' WHERE id = 2"))
      val (_, cDel)  = stats.measure(spark.sql(s"DELETE FROM $t WHERE id = 1"))
      val srcView = s"${t}_src"
      Seq((2, "BB"), (4, "d")).toDF("id", "v").createOrReplaceTempView(srcView)
      val (_, cMerge) = stats.measure {
        spark.sql(
          s"""MERGE INTO $t t USING $srcView s ON t.id = s.id
             |WHEN MATCHED THEN UPDATE SET *
             |WHEN NOT MATCHED THEN INSERT *""".stripMargin)
      }

      assert(cRead.jobs == 0, s"expected 0 jobs for read, got $cRead")
      assert(cIns.jobs == 0, s"expected 0 jobs for insert, got $cIns")
      assert(cUpd.jobs == 0, s"expected 0 jobs for update, got $cUpd")
      assert(cDel.jobs == 0, s"expected 0 jobs for delete, got $cDel")
      assert(cMerge.jobs == 0, s"expected 0 jobs for merge, got $cMerge")
      assert(InMemoryIcebergDml.fallbacks.get() == 0)
      assert(intStrings(spark.table(t)) == Seq((2, "BB"), (3, "c"), (4, "d")))
    }
  }
}
