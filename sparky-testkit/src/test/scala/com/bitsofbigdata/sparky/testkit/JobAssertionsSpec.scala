package com.bitsofbigdata.sparky.testkit

import com.bitsofbigdata.sparky.testkit.JobAssertions._
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

class JobAssertionsSpec extends AnyFunSuite {

  private lazy val spark: SparkSession = SparkyTestSession.getOrCreate()

  test("single stage, max jobs and counts") {
    import spark.implicits._
    val df = Seq((1, "a"), (2, "b"), (1, "c")).toDF("k", "v")
    assert(rewritesPlans(spark))
    assert(assertSingleStage(spark)(df.groupBy("k").count().collect().length) == 2)
    assertMaxJobs(spark, 1)(df.count())
    val (_, counts) = withJobCounts(spark)(df.repartition(3).count())
    assert(counts.multiStageJobs == 1)
    intercept[AssertionError](assertSingleStage(spark)(df.repartition(3).count()))
    intercept[AssertionError](assertMaxJobs(spark, 0)(df.count()))
  }
}
