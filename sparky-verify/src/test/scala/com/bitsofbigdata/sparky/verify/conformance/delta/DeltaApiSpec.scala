package com.bitsofbigdata.sparky.verify.conformance.delta

import io.delta.tables.DeltaTable
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions._

/**
 * The three Delta API surfaces tests use: path-based `format("delta")` reads/writes, the
 * `DeltaTable` API, and SQL with catalog tables. Same assertions with stock and nano settings.
 */
class DeltaApiSpec extends DeltaDualModeSuite {

  private def kv(rows: (Int, String)*) = {
    val s = spark
    import s.implicits._
    rows.toDF("id", "v")
  }

  // ---- format("delta")

  dualTest("write, append, overwrite and read by path") {
    val path = newPath()
    kv(1 -> "a", 2 -> "b").write.format("delta").save(path)
    kv(3 -> "c").write.format("delta").mode("append").save(path)
    assert(intStrings(delta(path)) == Seq(1 -> "a", 2 -> "b", 3 -> "c"))
    kv(9 -> "z").write.format("delta").mode("overwrite").save(path)
    assert(intStrings(delta(path)) == Seq(9 -> "z"))
    assert(operations(path) == Seq("WRITE", "WRITE", "WRITE"))
  }

  dualTest("replaceWhere overwrites only matching rows and rejects rows outside the predicate") {
    val path = newPath()
    kv(1 -> "a", 2 -> "b", 3 -> "c").write.format("delta").save(path)
    kv(2 -> "B", 3 -> "C").write.format("delta").mode("overwrite").option("replaceWhere", "id >= 2").save(path)
    assert(intStrings(delta(path)) == Seq(1 -> "a", 2 -> "B", 3 -> "C"))
    val condition = errorCondition {
      kv(1 -> "x").write.format("delta").mode("overwrite").option("replaceWhere", "id >= 2").save(path)
    }
    assert(condition == "DELTA_REPLACE_WHERE_MISMATCH")
    assert(intStrings(delta(path)) == Seq(1 -> "a", 2 -> "B", 3 -> "C"))
  }

  dualTest("partitioned table with dynamic partition overwrite") {
    val s = spark
    import s.implicits._
    val path = newPath()
    Seq((1, "a", "p1"), (2, "b", "p1"), (3, "c", "p2")).toDF("id", "v", "p")
      .write.format("delta").partitionBy("p").save(path)
    Seq((4, "d", "p2")).toDF("id", "v", "p")
      .write.format("delta").mode("overwrite").option("partitionOverwriteMode", "dynamic").save(path)
    val rows = delta(path).select("id", "v", "p").collect().map(r => (r.getInt(0), r.getString(1), r.getString(2))).toSeq.sorted
    assert(rows == Seq((1, "a", "p1"), (2, "b", "p1"), (4, "d", "p2")))
    assert(delta(path).where($"p" === "p1").count() == 2)
  }

  dualTest("schema enforcement and mergeSchema") {
    val s = spark
    import s.implicits._
    val path = newPath()
    kv(1 -> "a").write.format("delta").save(path)
    val wider = Seq((2, "b", 20L)).toDF("id", "v", "extra")
    val mismatch = if (spark.version.startsWith("3.")) "_LEGACY_ERROR_TEMP_DELTA_0007" else "DELTA_METADATA_MISMATCH"
    assert(errorCondition(wider.write.format("delta").mode("append").save(path)) == mismatch)
    wider.write.format("delta").mode("append").option("mergeSchema", "true").save(path)
    val rows = delta(path).orderBy("id").collect().map(r => (r.getInt(0), r.getString(1), Option(r.get(2)))).toSeq
    assert(rows == Seq((1, "a", None), (2, "b", Some(20L))))
  }

  // ---- DeltaTable API

  dualTest("DeltaTable merge: conditional update, delete, insert") {
    val path = newPath()
    kv(1 -> "a", 2 -> "b", 3 -> "c").write.format("delta").save(path)
    table(path).as("t")
      .merge(kv(1 -> "A", 2 -> "DELETE", 4 -> "d").as("s"), "t.id = s.id")
      .whenMatched("s.v = 'DELETE'").delete()
      .whenMatched().updateAll()
      .whenNotMatched().insertAll()
      .execute()
    assert(intStrings(delta(path)) == Seq(1 -> "A", 3 -> "c", 4 -> "d"))
    val m = lastMetrics(path)
    assert((m("numTargetRowsUpdated"), m("numTargetRowsDeleted"), m("numTargetRowsInserted"), m("numSourceRows")) ==
      (("1", "1", "1", "3")))
  }

  dualTest("DeltaTable merge: not-matched-by-source clauses") {
    val path = newPath()
    kv(1 -> "a", 2 -> "b", 3 -> "c").write.format("delta").save(path)
    table(path).as("t")
      .merge(kv(1 -> "A").as("s"), "t.id = s.id")
      .whenMatched().updateAll()
      .whenNotMatchedBySource("t.id = 2").delete()
      .whenNotMatchedBySource().updateExpr(Map("v" -> "upper(t.v)"))
      .execute()
    assert(intStrings(delta(path)) == Seq(1 -> "A", 3 -> "C"))
  }

  dualTest("DeltaTable merge: two source rows matching one target row is an error") {
    val path = newPath()
    kv(1 -> "a").write.format("delta").save(path)
    val condition = errorCondition {
      table(path).as("t").merge(kv(1 -> "x", 1 -> "y").as("s"), "t.id = s.id").whenMatched().updateAll().execute()
    }
    assert(condition == "DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE")
    assert(intStrings(delta(path)) == Seq(1 -> "a"))
  }

  dualTest("DeltaTable update, delete and history") {
    val path = newPath()
    kv((1 to 10).map(i => i -> s"v$i"): _*).write.format("delta").save(path)
    table(path).update(col("id") > 8, Map("v" -> lit("big")))
    assert(lastMetrics(path)("numUpdatedRows") == "2")
    table(path).delete(col("id") <= 3)
    assert(lastMetrics(path)("numDeletedRows") == "3")
    assert(intStrings(delta(path)) == (4 to 8).map(i => i -> s"v$i") ++ Seq(9 -> "big", 10 -> "big"))
    assert(operations(path) == Seq("WRITE", "UPDATE", "DELETE"))
  }

  dualTest("DeltaTable builder creates a table with a generated column") {
    val path = newPath()
    DeltaTable.create(spark)
      .location(path)
      .addColumn("id", "INT")
      .addColumn(DeltaTable.columnBuilder("double_id").dataType("INT").generatedAlwaysAs("id * 2").build())
      .execute()
    kv(1 -> "ignored").select("id").write.format("delta").mode("append").save(path)
    assert(delta(path).collect().map(r => (r.getInt(0), r.getInt(1))).toSeq == Seq((1, 2)))
  }

  // ---- SQL and catalog tables

  dualTest("SQL: CREATE TABLE, INSERT, UPDATE, DELETE, MERGE INTO") {
    val t = newTable("sql_dml")
    spark.sql(s"CREATE TABLE $t (id INT, v STRING) USING delta")
    spark.sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    spark.sql(s"UPDATE $t SET v = 'B' WHERE id = 2")
    spark.sql(s"DELETE FROM $t WHERE id = 3")
    spark.sql(s"""MERGE INTO $t t USING (SELECT * FROM VALUES (1, 'A'), (4, 'd') AS s(id, v)) s ON t.id = s.id
                 |WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""".stripMargin)
    assert(intStrings(spark.table(t)) == Seq(1 -> "A", 2 -> "B", 4 -> "d"))
    val ops = spark.sql(s"DESCRIBE HISTORY $t").orderBy("version").select("operation").collect().map(_.getString(0)).toSeq
    assert(ops == Seq("CREATE TABLE", "WRITE", "UPDATE", "DELETE", "MERGE"))
  }

  dualTest("saveAsTable, CTAS and catalog reads") {
    val t1 = newTable("saved")
    val t2 = newTable("ctas")
    kv(1 -> "a", 2 -> "b").write.format("delta").saveAsTable(t1)
    kv(3 -> "c").write.format("delta").mode("append").saveAsTable(t1)
    spark.sql(s"CREATE TABLE $t2 USING delta AS SELECT id, upper(v) AS v FROM $t1 WHERE id > 1")
    assert(intStrings(spark.table(t1)) == Seq(1 -> "a", 2 -> "b", 3 -> "c"))
    assert(intStrings(spark.table(t2)) == Seq(2 -> "B", 3 -> "C"))
    assert(spark.sql(s"DESCRIBE DETAIL $t2").select("format").collect().head.getString(0) == "delta")
  }

  dualTest("SQL on a path: delta.`path`") {
    val path = newPath()
    kv(1 -> "a").write.format("delta").save(path)
    spark.sql(s"INSERT INTO delta.`$path` VALUES (2, 'b')")
    assert(intStrings(spark.sql(s"SELECT * FROM delta.`$path`")) == Seq(1 -> "a", 2 -> "b"))
  }

  // ---- tables shared between engines (not dual: switches settings mid-test)

  test("a table written under nano settings is read and continued by stock settings, and back") {
    import com.bitsofbigdata.sparky.verify.conformance.Mode
    val s = spark
    import s.implicits._
    val path = workDir.resolve("cross-engine-table").toString
    def rows = intStrings(delta(path))
    env.withMode(spark, Mode.Profile) {
      Seq((1, "a"), (2, "b")).toDF("id", "v").write.format("delta").partitionBy("v").save(path)
      table(path).as("t").merge(Seq((2, "b"), (3, "c")).toDF("id", "v").as("s"), "t.id = s.id")
        .whenMatched().updateExpr(Map("id" -> "t.id * 10")).whenNotMatched().insertAll().execute()
    }
    val nanoRows = env.withMode(spark, Mode.Profile)(rows)
    env.withMode(spark, Mode.Stock) {
      DeltaLog.clearCache()
      assert(rows == nanoRows && rows == Seq((1, "a"), (3, "c"), (20, "b")))
      assert(operations(path) == Seq("WRITE", "MERGE"))
      table(path).delete("id = 1")
      Seq((4, "d")).toDF("id", "v").write.format("delta").mode("append").save(path)
      table(path).updateExpr("id = 4", Map("v" -> "'d2'"))
    }
    env.withMode(spark, Mode.Profile) {
      DeltaLog.clearCache()
      assert(rows == Seq((3, "c"), (4, "d2"), (20, "b")))
      assert(intStrings(spark.read.format("delta").option("versionAsOf", 1).load(path)) == Seq((1, "a"), (3, "c"), (20, "b")))
      assert(operations(path) == Seq("WRITE", "MERGE", "DELETE", "WRITE", "UPDATE"))
    }
  }
}
