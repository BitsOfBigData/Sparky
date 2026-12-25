package com.bitsofbigdata.sparky.verify.conformance.delta

import com.bitsofbigdata.sparky.ProfileLevel
import com.bitsofbigdata.sparky.verify.conformance.Mode
import io.delta.tables.DeltaTable
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.delta.sparky.InMemoryMergeCommand

/**
 * N3: the in-memory MERGE, UPDATE and DELETE give the same table, the same returned counts, the
 * same operation metrics and the same errors as Delta's commands. Every scenario runs twice in nano mode on identical
 * fresh tables, once with Delta's command and once with nano's, and the outcomes are compared.
 */
class InMemoryDmlSpec extends DeltaDualModeSuite {

  override protected def requiredLevel: ProfileLevel = ProfileLevel.PATCHED_ENGINE

  private val comparedMetrics = Seq(
    "numSourceRows", "numTargetRowsInserted", "numTargetRowsUpdated", "numTargetRowsMatchedUpdated",
    "numTargetRowsNotMatchedBySourceUpdated", "numTargetRowsDeleted", "numTargetRowsMatchedDeleted",
    "numTargetRowsNotMatchedBySourceDeleted", "numTargetRowsCopied", "numTargetFilesRemoved", "numTargetFilesAdded",
    "numOutputRows", "numUpdatedRows", "numDeletedRows", "numCopiedRows", "numRemovedFiles", "numAddedFiles")

  private final case class Outcome(rows: Seq[Row], returned: Seq[Row], metrics: Map[String, String], error: Option[String])

  /** Runs `merge` on a fresh table made by `setup`, with Delta's or nano's MERGE. */
  private def outcome(nano: Boolean, expectNano: Boolean = true)(setup: String => Unit)(merge: String => DataFrame): Outcome =
    env.withMode(spark, Mode.Profile) {
      spark.conf.set(InMemoryMergeCommand.Enabled, nano.toString)
      try {
        val path = newPath(if (nano) "nano" else "delta")
        setup(path)
        val runsBefore = InMemoryMergeCommand.runs.get()
        val result = scala.util.Try(merge(path).collect().toSeq)
        if (nano && result.isSuccess && expectNano)
          assert(InMemoryMergeCommand.runs.get() > runsBefore, s"nano DML did not run: ${InMemoryMergeCommand.lastFallbackReason}")
        val rows = delta(path).collect().toSeq.sortBy(_.toString)
        val metrics = if (result.isSuccess && Set("MERGE", "UPDATE", "DELETE").contains(operations(path).last)) {
          lastMetrics(path).filter { case (k, _) => comparedMetrics.contains(k) }
        } else Map.empty[String, String]
        Outcome(rows, result.getOrElse(Nil), metrics, result.failed.toOption.map(errorOf))
      } finally spark.conf.unset(InMemoryMergeCommand.Enabled)
    }

  private def errorOf(t: Throwable): String =
    Iterator.iterate(t)(_.getCause).takeWhile(_ != null).collectFirst {
      case s: org.apache.spark.SparkThrowable if org.apache.spark.sql.sparky.SparkSessionCompat.errorCondition(s) != null =>
        org.apache.spark.sql.sparky.SparkSessionCompat.errorCondition(s)
    }.getOrElse(t.getClass.getName)

  private def sameAsDelta(name: String, expectNano: Boolean = true)(setup: String => Unit)(merge: String => DataFrame): Unit =
    test(s"in-memory DML = Delta: $name") {
      val expected = outcome(nano = false)(setup)(merge)
      val actual = outcome(nano = true, expectNano)(setup)(merge)
      assert(actual.error == expected.error, "error")
      assert(actual.rows == expected.rows, "table contents")
      assert(actual.returned == expected.returned, "returned counts")
      assert(actual.metrics == expected.metrics, "operation metrics")
    }

  private def seed(path: String, rows: Seq[(Int, String, Int)], partitioned: Boolean = false): Unit = {
    val s = spark
    import s.implicits._
    val w = rows.toDF("id", "v", "n").write.format("delta")
    (if (partitioned) w.partitionBy("n") else w).save(path)
  }
  private val base = (1 to 6).map(i => (i, s"v$i", i % 2))
  private def src(rows: (Int, String, Int)*): DataFrame = {
    val s = spark
    import s.implicits._
    rows.toDF("id", "v", "n")
  }
  private def t(path: String) = DeltaTable.forPath(spark, path).as("t")

  sameAsDelta("MERGE upsert: update matched, insert not matched")(seed(_, base)) { p =>
    t(p).merge(src((2, "two", 0), (7, "seven", 1)).as("s"), "t.id = s.id")
      .whenMatched().updateAll().whenNotMatched().insertAll().execute()
    spark.emptyDataFrame
  }

  sameAsDelta("conditional clauses: first applicable wins, unmatched-by-clause rows copied")(seed(_, base)) { p =>
    t(p).merge(src((1, "a", 1), (2, "b", 0), (3, "c", 1), (9, "i", 1), (10, "j", 0)).as("s"), "t.id = s.id")
      .whenMatched("s.v = 'a'").delete()
      .whenMatched("t.n = 0").updateExpr(Map("v" -> "concat(t.v, s.v)"))
      .whenNotMatched("s.n = 1").insertAll()
      .execute()
    spark.emptyDataFrame
  }

  sameAsDelta("not matched by source: update and delete")(seed(_, base)) { p =>
    t(p).merge(src((1, "x", 1), (2, "y", 0)).as("s"), "t.id = s.id")
      .whenMatched().updateAll()
      .whenNotMatchedBySource("t.n = 1").delete()
      .whenNotMatchedBySource().updateExpr(Map("v" -> "'orphan'"))
      .execute()
    spark.emptyDataFrame
  }

  sameAsDelta("matched-only with no applicable clause leaves files untouched")(seed(_, base)) { p =>
    t(p).merge(src((1, "x", 1), (4, "y", 0)).as("s"), "t.id = s.id")
      .whenMatched("s.v = 'nothing'").updateAll()
      .execute()
    spark.emptyDataFrame
  }

  sameAsDelta("insert-only")(seed(_, base)) { p =>
    t(p).merge(src((1, "dup", 1), (8, "eight", 0)).as("s"), "t.id = s.id").whenNotMatched().insertAll().execute()
    spark.emptyDataFrame
  }

  sameAsDelta("two source rows matching one target row is an error")(seed(_, base)) { p =>
    t(p).merge(src((2, "a", 0), (2, "b", 0)).as("s"), "t.id = s.id").whenMatched().updateAll().execute()
    spark.emptyDataFrame
  }

  sameAsDelta("... except for a single unconditional delete")(seed(_, base)) { p =>
    t(p).merge(src((2, "a", 0), (2, "b", 0), (3, "c", 1)).as("s"), "t.id = s.id").whenMatched().delete().execute()
    spark.emptyDataFrame
  }

  sameAsDelta("partitioned target, non-equi residual condition")(seed(_, base, partitioned = true)) { p =>
    t(p).merge(src((2, "zz", 0), (3, "a", 1), (5, "zz", 1)).as("s"), "t.id = s.id AND t.v < s.v")
      .whenMatched().updateExpr(Map("v" -> "s.v")).whenNotMatched().insertAll().execute()
    spark.emptyDataFrame
  }

  sameAsDelta("null keys never match")(seed(_, Seq((1, "a", 1), (2, null, 0)))) { p =>
    val s = spark
    import s.implicits._
    val source = Seq((Option.empty[Int], "n", 0), (Some(1), "one", 1)).toDF("id", "v", "n")
    t(p).merge(source.as("s"), "t.id = s.id").whenMatched().updateAll().whenNotMatched().insertAll().execute()
    spark.emptyDataFrame
  }

  sameAsDelta("condition on expressions and a cross-type key")(seed(_, base)) { p =>
    val source = spark.range(1, 4).selectExpr("id * 2 AS key", "concat('k', id) AS v")
    t(p).merge(source.as("s"), "cast(t.id AS BIGINT) = s.key")
      .whenMatched().updateExpr(Map("v" -> "s.v")).whenNotMatched().insertExpr(Map("id" -> "cast(s.key AS INT)", "v" -> "s.v", "n" -> "-1"))
      .execute()
    spark.emptyDataFrame
  }

  sameAsDelta("SQL MERGE INTO with UPDATE SET * / INSERT * and returned counts")(seed(_, base)) { p =>
    spark.sql(
      s"""MERGE INTO delta.`$p` t USING (SELECT 3 AS id, 'three' AS v, 1 AS n UNION ALL SELECT 11, 'eleven', 1) s
         |ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""".stripMargin)
  }

  sameAsDelta("CHECK constraint violated by an update")(p => {
    seed(p, base)
    spark.sql(s"ALTER TABLE delta.`$p` ADD CONSTRAINT positive CHECK (id > 0)")
  }) { p =>
    t(p).merge(src((2, "x", 0)).as("s"), "t.id = s.id").whenMatched().updateExpr(Map("id" -> "-1")).execute()
    spark.emptyDataFrame
  }

  sameAsDelta("empty source")(seed(_, base)) { p =>
    t(p).merge(src().as("s"), "t.id = s.id").whenMatched().updateAll().whenNotMatched().insertAll().execute()
    spark.emptyDataFrame
  }

  // ---- UPDATE

  sameAsDelta("UPDATE with a data condition")(seed(_, base)) { p =>
    spark.sql(s"UPDATE delta.`$p` SET v = upper(v), n = n + 10 WHERE id > 3")
  }

  sameAsDelta("UPDATE on partition columns only (whole partitions rewritten)")(seed(_, base, partitioned = true)) { p =>
    spark.sql(s"UPDATE delta.`$p` SET v = 'odd' WHERE n = 1")
  }

  sameAsDelta("UPDATE without condition")(seed(_, base)) { p =>
    DeltaTable.forPath(spark, p).updateExpr(Map("v" -> "concat(v, '!')"))
    spark.emptyDataFrame
  }

  sameAsDelta("UPDATE matching nothing")(seed(_, base)) { p =>
    spark.sql(s"UPDATE delta.`$p` SET v = 'x' WHERE id > 100")
  }

  sameAsDelta("UPDATE violating a CHECK constraint")(p => {
    seed(p, base)
    spark.sql(s"ALTER TABLE delta.`$p` ADD CONSTRAINT positive CHECK (id > 0)")
  }) { p =>
    spark.sql(s"UPDATE delta.`$p` SET id = -id WHERE id = 2")
  }

  // ---- DELETE

  sameAsDelta("DELETE with a data condition (nulls kept)")(seed(_, base :+ ((7, null, 1)))) { p =>
    spark.sql(s"DELETE FROM delta.`$p` WHERE v IN ('v2', 'v5') OR v = 'none'")
  }

  sameAsDelta("DELETE on partition columns only (whole files, no scan)")(seed(_, base, partitioned = true)) { p =>
    spark.sql(s"DELETE FROM delta.`$p` WHERE n = 0")
  }

  sameAsDelta("DELETE without condition")(seed(_, base)) { p =>
    spark.sql(s"DELETE FROM delta.`$p`")
  }

  sameAsDelta("DELETE matching nothing")(seed(_, base)) { p =>
    spark.sql(s"DELETE FROM delta.`$p` WHERE id > 100")
  }

  sameAsDelta("DELETE with a subquery falls back to Delta", expectNano = false)(seed(_, base)) { p =>
    spark.sql(s"DELETE FROM delta.`$p` WHERE id IN (SELECT id + 1 FROM delta.`$p` WHERE n = 0)")
  }

  test("idempotent foreachBatch-style MERGE (txnAppId/txnVersion) is applied once") {
    env.withMode(spark, Mode.Profile) {
      val p = newPath("txn")
      seed(p, base)
      def upsert(): Unit = {
        spark.conf.set("spark.databricks.delta.write.txnAppId", "app")
        spark.conf.set("spark.databricks.delta.write.txnVersion", "1")
        try t(p).merge(src((1, "x", 1)).as("s"), "t.id = s.id")
          .whenMatched().updateExpr(Map("v" -> "concat(t.v, '+')")).execute()
        finally {
          spark.conf.unset("spark.databricks.delta.write.txnAppId")
          spark.conf.unset("spark.databricks.delta.write.txnVersion")
        }
      }
      val runs = InMemoryMergeCommand.runs.get()
      upsert(); upsert()
      assert(InMemoryMergeCommand.runs.get() == runs + 1)
      assert(delta(p).where("id = 1").select("v").first().getString(0) == "v1+")
    }
  }

  test("unsupported tables fall back to Delta's MERGE: deletion vectors, schema evolution") {
    env.withMode(spark, Mode.Profile) {
      val dv = newPath("dv")
      src((1, "a", 1), (2, "b", 0)).write.format("delta").option("delta.enableDeletionVectors", "true").save(dv)
      val fallbacks = InMemoryMergeCommand.fallbacks.get()
      t(dv).merge(src((2, "x", 0)).as("s"), "t.id = s.id").whenMatched().delete().execute()
      assert(InMemoryMergeCommand.fallbacks.get() == fallbacks + 1)
      assert(delta(dv).count() == 1)

      val evo = newPath("evo")
      seed(evo, base)
      spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
      try {
        val s = spark
        import s.implicits._
        t(evo).merge(Seq((1, "x", 1, 2.5)).toDF("id", "v", "n", "extra").as("s"), "t.id = s.id")
          .whenMatched().updateAll().execute()
      } finally spark.conf.unset("spark.databricks.delta.schema.autoMerge.enabled")
      assert(InMemoryMergeCommand.fallbacks.get() == fallbacks + 2)
      assert(delta(evo).columns.contains("extra"))
    }
  }

  dualTest("MERGE in nano mode runs without Delta's MERGE jobs") {
    val p = newPath("jobs")
    seed(p, base)
    val (_, counts) = stats.measure {
      t(p).merge(src((2, "two", 0), (7, "seven", 1)).as("s"), "t.id = s.id")
        .whenMatched().updateAll().whenNotMatched().insertAll().execute()
    }
    assert(intStrings(delta(p).select("id", "v")).take(2) == Seq((1, "v1"), (2, "two")))
    if (patchedEngine) assert(counts.jobs <= 3, s"read target, read source, write: $counts")
  }
}
