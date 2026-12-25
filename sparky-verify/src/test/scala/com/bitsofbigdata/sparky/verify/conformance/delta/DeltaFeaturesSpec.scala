package com.bitsofbigdata.sparky.verify.conformance.delta

import java.nio.file.{Files, Paths}
import io.delta.tables.DeltaTable

import com.bitsofbigdata.sparky.internal.JavaCompat._

import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions._

/** Delta table features under stock and nano settings. */
class DeltaFeaturesSpec extends DeltaDualModeSuite {

  private def kv(rows: (Int, String)*) = {
    val s = spark
    import s.implicits._
    rows.toDF("id", "v")
  }

  private def range(path: String, from: Int, to: Int): Unit =
    kv((from to to).map(i => i -> s"v$i"): _*).write.format("delta").mode("append").save(path)

  private def logFiles(path: String): Seq[String] =
    Files.list(Paths.get(path, "_delta_log")).iterator().asScala.map(_.getFileName.toString).toSeq.sorted

  private def dataFiles(path: String): Int =
    Files.walk(Paths.get(path)).iterator().asScala.count(p => p.toString.endsWith(".parquet") && !p.toString.contains("_delta_log"))

  // ---- time travel and restore

  dualTest("time travel by version and timestamp, and RESTORE") {
    val path = newPath()
    kv(1 -> "a").write.format("delta").save(path)
    kv(2 -> "b").write.format("delta").mode("append").save(path)
    table(path).delete(col("id") === 1)
    assert(intStrings(spark.read.format("delta").option("versionAsOf", 1).load(path)) == Seq(1 -> "a", 2 -> "b"))
    assert(intStrings(spark.sql(s"SELECT * FROM delta.`$path` VERSION AS OF 0")) == Seq(1 -> "a"))
    val ts1 = table(path).history().where("version = 1").select("timestamp").collect().head.getTimestamp(0)
    assert(intStrings(spark.read.format("delta").option("timestampAsOf", ts1.toString).load(path)) == Seq(1 -> "a", 2 -> "b"))
    spark.sql(s"RESTORE TABLE delta.`$path` TO VERSION AS OF 0")
    assert(intStrings(delta(path)) == Seq(1 -> "a"))
    assert(operations(path).last == "RESTORE")
  }

  // ---- deletion vectors

  dualTest("deletion vectors: DELETE, UPDATE and MERGE read back correctly") {
    val t = newTable("dv")
    spark.sql(s"CREATE TABLE $t (id INT, v STRING) USING delta TBLPROPERTIES ('delta.enableDeletionVectors' = true)")
    spark.sql(s"INSERT INTO $t SELECT id, concat('v', id) FROM range(1, 101) AS r(id)")
    spark.sql(s"DELETE FROM $t WHERE id % 10 = 0")
    val deleteMetrics = spark.sql(s"DESCRIBE HISTORY $t LIMIT 1").select("operationMetrics").collect().head.getMap[String, String](0)
    assert(deleteMetrics("numDeletionVectorsAdded").toInt >= 1, deleteMetrics)
    assert(deleteMetrics("numDeletedRows") == "10")
    spark.sql(s"UPDATE $t SET v = 'u' WHERE id < 5")
    spark.sql(s"MERGE INTO $t t USING (SELECT 5 AS id, 'm' AS v UNION ALL SELECT 200, 'new') s ON t.id = s.id " +
      "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
    val expected = (1 to 100).filter(_ % 10 != 0).map(i => i -> (if (i < 5) "u" else if (i == 5) "m" else s"v$i")) :+ (200 -> "new")
    assert(intStrings(spark.table(t)) == expected.sorted)
  }

  // ---- change data feed

  dualTest("change data feed records inserts, update pre/post images and deletes") {
    val t = newTable("cdf")
    spark.sql(s"CREATE TABLE $t (id INT, v STRING) USING delta TBLPROPERTIES ('delta.enableChangeDataFeed' = true)")
    spark.sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    spark.sql(s"UPDATE $t SET v = 'B' WHERE id = 2")
    spark.sql(s"DELETE FROM $t WHERE id = 3")
    spark.sql(s"MERGE INTO $t t USING (SELECT 1 AS id, 'A' AS v UNION ALL SELECT 4, 'd') s ON t.id = s.id " +
      "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
    val changes = spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", 1).table(t)
      .select("id", "v", "_change_type", "_commit_version").collect()
      .map(r => (r.getInt(0), r.getString(1), r.getString(2), r.getLong(3))).toSeq.sorted
    assert(changes == Seq(
      (1, "A", "update_postimage", 4L), (1, "a", "insert", 1L), (1, "a", "update_preimage", 4L),
      (2, "B", "update_postimage", 2L), (2, "b", "insert", 1L), (2, "b", "update_preimage", 2L),
      (3, "c", "delete", 3L), (3, "c", "insert", 1L),
      (4, "d", "insert", 4L)).sorted)
  }

  // ---- column mapping, constraints, identity

  dualTest("column mapping: rename and drop columns") {
    val t = newTable("colmap")
    spark.sql(s"CREATE TABLE $t (id INT, v STRING, extra STRING) USING delta " +
      "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
    spark.sql(s"INSERT INTO $t VALUES (1, 'a', 'x'), (2, 'b', 'y')")
    spark.sql(s"ALTER TABLE $t RENAME COLUMN v TO value")
    spark.sql(s"ALTER TABLE $t DROP COLUMN extra")
    assert(spark.table(t).columns.toSeq == Seq("id", "value"))
    assert(intStrings(spark.table(t)) == Seq(1 -> "a", 2 -> "b"))
    spark.sql(s"UPDATE $t SET value = 'B' WHERE id = 2")
    assert(intStrings(spark.table(t)) == Seq(1 -> "a", 2 -> "B"))
  }

  dualTest("CHECK and NOT NULL constraints reject violating writes atomically") {
    val t = newTable("constraints")
    spark.sql(s"CREATE TABLE $t (id INT, v STRING NOT NULL) USING delta")
    spark.sql(s"ALTER TABLE $t ADD CONSTRAINT positive CHECK (id > 0)")
    spark.sql(s"INSERT INTO $t VALUES (1, 'a')")
    assert(errorCondition(spark.sql(s"INSERT INTO $t VALUES (2, 'b'), (-1, 'bad')")) == "DELTA_VIOLATE_CONSTRAINT_WITH_VALUES")
    assert(errorCondition(spark.sql(s"INSERT INTO $t VALUES (3, 'c'), (4, null)")) == "DELTA_NOT_NULL_CONSTRAINT_VIOLATED")
    assert(intStrings(spark.table(t)) == Seq(1 -> "a"))
  }

  dualTest("identity columns generate unique, increasing values") {
    val t = newTable("identity")
    if (spark.version.startsWith("3.")) {
      // Spark 3.5 cannot parse identity DDL. Delta 3.3 exposes it through the builder.
      DeltaTable.create(spark).tableName(t)
        .addColumn(DeltaTable.columnBuilder(spark, "id").dataType("BIGINT").generatedAlwaysAsIdentity().build())
        .addColumn("v", "STRING")
        .execute()
    } else {
      spark.sql(s"CREATE TABLE $t (id BIGINT GENERATED ALWAYS AS IDENTITY, v STRING) USING delta")
    }
    spark.sql(s"INSERT INTO $t (v) SELECT concat('v', id) FROM range(0, 20) AS r(id)")
    spark.sql(s"INSERT INTO $t (v) VALUES ('later')")
    val ids = spark.table(t).collect().map(r => (r.getLong(0), r.getString(1)))
    assert(ids.map(_._1).distinct.length == 21)
    // values are unique, not necessarily consecutive (allocation depends on partitioning)
    assert(ids.find(_._2 == "later").get._1 > ids.filter(_._2 != "later").map(_._1).max)
  }

  // ---- schema evolution

  dualTest("MERGE with schema evolution adds a source column") {
    val s = spark
    import s.implicits._
    val path = newPath()
    kv(1 -> "a", 2 -> "b").write.format("delta").save(path)
    val source = Seq((2, "B", 20L), (3, "c", 30L)).toDF("id", "v", "score")
    table(path).as("t").merge(source.as("s"), "t.id = s.id")
      .withSchemaEvolution()
      .whenMatched().updateAll()
      .whenNotMatched().insertAll()
      .execute()
    val rows = delta(path).orderBy("id").collect().map(r => (r.getInt(0), r.getString(1), Option(r.get(2)))).toSeq
    assert(rows == Seq((1, "a", None), (2, "B", Some(20L)), (3, "c", Some(30L))))
  }

  // ---- log maintenance: checkpoints, OPTIMIZE, VACUUM

  dualTest("checkpoints are written at the table's interval and a cold read uses them") {
    val path = newPath()
    kv(0 -> "v0").write.format("delta").option("delta.checkpointInterval", "2").save(path)
    (1 to 4).foreach(i => range(path, i, i))
    assert(logFiles(path).count(_.endsWith(".checkpoint.parquet")) == 2, logFiles(path))
    DeltaLog.clearCache()
    assert(intStrings(delta(path)) == (0 to 4).map(i => i -> s"v$i"))
    assert(deltaLog(path).update().version == 4)
  }

  dualTest("documented deviation: tables created under nano store delta.checkpointInterval=100") {
    val path = newPath()
    kv(1 -> "a").write.format("delta").save(path)
    val props = deltaLog(path).update().metadata.configuration
    // properties.defaults.* become table properties at creation, i.e. part of the table's metadata
    if (isProfile) assert(props.get("delta.checkpointInterval").contains("100"), props)
    else assert(!props.contains("delta.checkpointInterval"), props)
  }

  dualTest("OPTIMIZE compacts small files without changing data") {
    val path = newPath()
    (1 to 3).foreach(i => range(path, i * 10, i * 10 + 9))
    val before = intStrings(delta(path))
    spark.sql(s"OPTIMIZE delta.`$path`")
    val m = lastMetrics(path)
    assert(m("numAddedFiles") == "1" && m("numRemovedFiles").toInt >= 3, m)
    assert(intStrings(delta(path)) == before)
  }

  // VACUUM's recursive listing does an RDD-level repartition(defaultParallelism) inside Delta: one
  // extra stage that no plan rule can remove.
  dualTest("VACUUM removes unreferenced files and keeps the current version", singleStage = false) {
    val path = newPath()
    range(path, 1, 20)
    table(path).delete(col("id") > 10)
    val filesBefore = dataFiles(path)
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    try spark.sql(s"VACUUM delta.`$path` RETAIN 0 HOURS")
    finally spark.conf.unset("spark.databricks.delta.retentionDurationCheck.enabled")
    assert(dataFiles(path) < filesBefore)
    assert(intStrings(delta(path)) == (1 to 10).map(i => i -> s"v$i"))
  }

  dualTest("partitioned MERGE touches only matching partitions") {
    val s = spark
    import s.implicits._
    val path = newPath()
    Seq((1, "a", "p1"), (2, "b", "p2")).toDF("id", "v", "p").write.format("delta").partitionBy("p").save(path)
    table(path).as("t").merge(Seq((2, "B", "p2"), (3, "c", "p3")).toDF("id", "v", "p").as("s"), "t.p = s.p AND t.id = s.id")
      .whenMatched().updateAll().whenNotMatched().insertAll().execute()
    val rows = delta(path).collect().map(r => (r.getInt(0), r.getString(1), r.getString(2))).toSeq.sorted
    assert(rows == Seq((1, "a", "p1"), (2, "B", "p2"), (3, "c", "p3")))
  }
}
