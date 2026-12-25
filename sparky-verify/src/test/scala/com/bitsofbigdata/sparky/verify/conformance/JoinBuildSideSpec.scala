package com.bitsofbigdata.sparky.verify.conformance

import org.apache.spark.sql.DataFrame
import org.scalatest.BeforeAndAfterAll

/**
 * Broadcast nested-loop join build-side matrix (tiny M1_5 suite). Hints force the build side, so
 * outer joins with BuildLeft (unmatched build rows emitted in a separate pass) are covered.
 *
 * Known extra stage in nano: when the build side must emit its unmatched rows (full outer, or the
 * build side is the preserved side), `BroadcastNestedLoopJoinExec` merges per-partition "matched"
 * bitsets with an RDD-level `repartition(1)` inside the operator. That shuffle is not part of the
 * physical plan, so SingleStageRule cannot remove it; those tests opt out of the one-stage check.
 */
class JoinBuildSideSpec extends DualModeSuite with BeforeAndAfterAll {

  /** The build side emits unmatched rows: the operator's internal RDD shuffle adds a stage. */
  private val buildSideOuter = false

  private def leftDF: DataFrame = spark.read.parquet(workDir.resolve("left").toString) // (k, name): 1,2,3,99
  private def rightDF: DataFrame = spark.read.parquet(workDir.resolve("right").toString) // (rk, v): 1..6, 98

  override def beforeAll(): Unit = {
    val s = spark
    import s.implicits._
    Seq((1, "a"), (2, "b"), (3, "c"), (99, "z")).toDF("k", "name").write.parquet(workDir.resolve("left").toString)
    (Seq.range(1L, 7L).map(i => (i, i * 10L)) :+ ((98L, 980L))).toDF("rk", "v")
      .write.parquet(workDir.resolve("right").toString)
    rightDF.createOrReplaceTempView("m15_right_t")
  }

  dualTest("BNLJ left outer, BuildLeft, no matches: all left rows with nulls", singleStage = buildSideOuter) {
    val s = spark
    import s.implicits._
    val out = leftDF.hint("broadcast").join(rightDF, $"k" + 100L < $"rk", "left")
    val plan = out.queryExecution.executedPlan.toString
    assert(plan.contains("BroadcastNestedLoopJoin") && plan.contains("BuildLeft"), plan)
    assert(out.count() == 4)
    assert(out.filter($"v".isNull).count() == 4)
    assert(out.filter($"k" === 99).count() == 1)
  }

  dualTest("BNLJ left outer, BuildLeft: matched and unmatched rows", singleStage = buildSideOuter) {
    val s = spark
    import s.implicits._
    val out = leftDF.hint("broadcast").join(rightDF, $"k" < $"rk", "left")
    assert(out.count() == 16)
    assert(out.filter($"k" === 99 && $"v".isNull).count() == 1)
    assert(out.filter($"rk" === 98).count() == 3)
    assert(out.filter($"rk" === 1).count() == 0)
  }

  dualTest("BNLJ right outer, BuildLeft: unmatched right rows kept") {
    val s = spark
    import s.implicits._
    val out = leftDF.hint("broadcast").join(rightDF, $"k" + 100L < $"rk", "right")
    assert(out.count() == 7)
    assert(out.filter($"name".isNull).count() == 7)
  }

  dualTest("BNLJ full outer, BuildLeft: unmatched rows on both sides", singleStage = buildSideOuter) {
    val s = spark
    import s.implicits._
    val out = leftDF.hint("broadcast").join(rightDF, $"k" < $"rk", "full")
    assert(out.count() == 17)
    assert(out.filter($"k" === 99 && $"v".isNull).count() == 1)
    assert(out.filter($"rk" === 1 && $"name".isNull).count() == 1)
    assert(out.filter($"rk" === 98).count() == 3)
  }

  dualTest("BNLJ full outer, BuildRight: unmatched rows on both sides", singleStage = buildSideOuter) {
    val s = spark
    import s.implicits._
    val out = leftDF.join(rightDF.hint("broadcast"), $"k" < $"rk", "full")
    assert(out.count() == 17)
    assert(out.filter($"k" === 99 && $"v".isNull).count() == 1)
    assert(out.filter($"rk" === 1 && $"name".isNull).count() == 1)
  }

  dualTest("filtered aggregate") {
    val out = spark.sql("SELECT rk, sum(v) FILTER (WHERE rk > 3) AS s FROM m15_right_t GROUP BY rk")
      .collect().map(r => (r.getLong(0), if (r.isNullAt(1)) None else Some(r.getLong(1)))).toSeq.sortBy(_._1)
    assert(out == Seq((1L, None), (2L, None), (3L, None), (4L, Some(40L)), (5L, Some(50L)), (6L, Some(60L)),
      (98L, Some(980L))))
  }
}
