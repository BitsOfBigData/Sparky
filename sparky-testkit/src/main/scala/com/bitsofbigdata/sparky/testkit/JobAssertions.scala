package com.bitsofbigdata.sparky.testkit

import com.bitsofbigdata.sparky.{JobCounts, JobStats, ProfileLevel, SparkySession}
import org.apache.spark.sql.SparkSession

/**
 * Assertions on the scheduler work a block causes (jobs, stages, tasks), on any session. The
 * structural checks hold only when the session rewrites plans (profile `planRewrites` or higher);
 * on other sessions (`singleNodeConfig`, stock Spark) they are skipped, so the same test runs on
 * every profile. Failures throw `AssertionError`.
 *
 * {{{
 *   import com.bitsofbigdata.sparky.testkit.JobAssertions._
 *   val result = assertSingleStage(spark)(MyJob.latestPerKey(events).collect())
 * }}}
 */
@com.bitsofbigdata.sparky.Experimental
object JobAssertions {

  /** Runs `body` and returns its result with the scheduler work it caused. */
  def withJobCounts[T](spark: SparkSession)(body: => T): (T, JobCounts) = JobStats.of(spark.sparkContext).measure(body)

  /** `body` must not run any job with a shuffle stage left (every job one stage). */
  def assertSingleStage[T](spark: SparkSession)(body: => T): T = {
    val (result, counts) = withJobCounts(spark)(body)
    if (rewritesPlans(spark) && counts.multiStageJobs != 0)
      throw new AssertionError(s"expected every job to run as one stage, got $counts")
    result
  }

  /** `body` must run at most `max` Spark jobs. */
  def assertMaxJobs[T](spark: SparkSession, max: Int)(body: => T): T = {
    val (result, counts) = withJobCounts(spark)(body)
    if (rewritesPlans(spark) && counts.jobs > max)
      throw new AssertionError(s"expected at most $max jobs, got $counts")
    result
  }

  /** True when `spark` runs a Sparky profile that rewrites plans, i.e. the structural checks hold. */
  def rewritesPlans(spark: SparkSession): Boolean =
    SparkySession.profileOf(spark).exists(_.level.includes(ProfileLevel.PLAN_REWRITES))
}
