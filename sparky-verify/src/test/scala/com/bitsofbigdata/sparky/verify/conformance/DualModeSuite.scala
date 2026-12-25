package com.bitsofbigdata.sparky.verify.conformance

import java.nio.file.{Files, Path}

import com.bitsofbigdata.sparky.{JobCounts, JobStats, ProfileLevel, SparkyComponents}
import com.bitsofbigdata.sparky.verify.VerifyEnv
import org.apache.spark.sql.SparkSession
import org.scalatest.Outcome
import org.scalatest.funsuite.AnyFunSuite

/**
 * Each `dualTest` runs once per profile and once on stock in the highest requested profile JVM. The same assertions
 * (ground truth written in the test) must hold with stock settings and with the profile under test
 * (`-Dsparky.profile`). From `planRewrites` on, every job must also have run as a single stage (no
 * shuffle stage left), and on `patchedEngine` inline (no DAGScheduler job), unless the test opts out.
 *
 * The whole suite is canceled in the stock JVM, below [[requiredLevel]], or without one of
 * [[requiredComponents]].
 */
trait DualModeSuite extends AnyFunSuite {

  /** The session and settings the suite runs on (Delta suites bring their own). */
  protected def env: CompatEnv = CompatSession
  protected def spark: SparkSession = env.spark
  protected def stats: JobStats = env.stats

  /** Lowest profile level the suite is about. */
  protected def requiredLevel: ProfileLevel = ProfileLevel.SINGLE_NODE_CONFIG
  protected def requiredComponents: Seq[SparkyComponents] = Nil

  override def withFixture(test: NoArgTest): Outcome = {
    assume(VerifyEnv.profile.nonEmpty, "conformance compares stock with a profile; nothing to do in the stock JVM")
    assume(VerifyEnv.includes(requiredLevel), s"needs profile ${requiredLevel.profileName()} or above")
    requiredComponents.foreach(c => assume(VerifyEnv.has(c), s"needs component $c (-Dsparky.components)"))
    super.withFixture(test)
  }

  private var current: Mode = Mode.Stock
  protected def mode: Mode = current
  /** The test runs with the profile's settings (any level). */
  protected def isProfile: Boolean = current != Mode.Stock
  /** ... and the profile rewrites plans (`planRewrites` and above): structural assertions hold. */
  protected def rewritesPlans: Boolean = isProfile && VerifyEnv.includes(ProfileLevel.PLAN_REWRITES)
  /** ... and the profile replaces Spark internals (`patchedEngine`). */
  protected def patchedEngine: Boolean = isProfile && VerifyEnv.includes(ProfileLevel.PATCHED_ENGINE)

  protected lazy val workDir: Path = Files.createTempDirectory(getClass.getSimpleName)

  protected def dualTest(name: String, singleStage: Boolean = true)(body: => Any): Unit =
    Mode.all.foreach { m =>
      test(s"$name [${m.name}]") {
        current = m
        try {
          val (_, counts) = env.withMode(spark, m)(stats.measure(body))
          if (m != Mode.Stock && singleStage) {
            if (VerifyEnv.includes(ProfileLevel.PLAN_REWRITES))
              assert(counts.multiStageJobs == 0, s"${m.name}: every job should be one stage, got $counts")
            if (VerifyEnv.includes(ProfileLevel.PATCHED_ENGINE))
              assert(counts.schedulerJobs == 0, s"${m.name}: every job should run inline (no DAGScheduler job), got $counts")
          }
        } finally current = Mode.Stock
      }
    }

  /** From `planRewrites` on: `body` runs exactly one job with one stage and one task (inline on `patchedEngine`). */
  protected def oneTask[T](body: => T): T = {
    val (result, counts) = stats.measure(body)
    if (rewritesPlans) {
      val expected = JobCounts(1, 1, 1, 0, inlineJobs = if (patchedEngine) 1 else 0)
      assert(counts == expected, s"${mode.name}: expected $expected, got $counts")
    }
    result
  }
}
