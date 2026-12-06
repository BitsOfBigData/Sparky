package com.bitsofbigdata.sparky

import org.scalatest.funsuite.AnyFunSuite

/** Profile composition, without a SparkSession. */
class ProfilesSpec extends AnyFunSuite {

  test("every level contains the previous one") {
    val levels = Seq(SparkyProfiles.singleNodeConfig(), SparkyProfiles.planRewrites(), SparkyProfiles.patchedEngine())
    levels.sliding(2).foreach { case Seq(lower, higher) =>
      assert(lower.groupNames.forall(higher.groupNames.contains), s"$lower not in $higher")
    }
    assert(levels.map(_.name) == Seq("singleNodeConfig", "planRewrites", "patchedEngine"))
  }

  test("singleNodeConfig is settings only: no plan rule, no inline jobs") {
    val p = SparkyProfiles.singleNodeConfig()
    assert(!p.settings.contains(SparkyConf.SingleStageEnabled))
    assert(!p.settings.contains(SparkyConf.InlineEnabled))
    assert(!p.needsInlineContext)
    assert(p.settings(SparkyConf.TypedArrayFixEnabled) == "true")
    assert(p.settings("spark.sql.shuffle.partitions") == "1")
  }

  test("planRewrites switches SingleStageRule on, patchedEngine also inline jobs") {
    assert(SparkyProfiles.planRewrites().settings(SparkyConf.SingleStageEnabled) == "true")
    assert(!SparkyProfiles.planRewrites().needsInlineContext)
    assert(SparkyProfiles.patchedEngine().needsInlineContext)
  }

  test("without removes groups and rejects unknown ones") {
    val p = SparkyProfiles.planRewrites().without("codegen", "local-fs")
    assert(!p.groupNames.contains("codegen") && !p.groupNames.contains("local-fs"))
    assert(!p.settings.contains(SparkyConf.TypedArrayFixEnabled))
    intercept[IllegalArgumentException](SparkyProfiles.planRewrites().without("nope"))
  }

  test("fromName round-trips the profile name and components") {
    assert(SparkyProfiles.fromName("planRewrites", "") == SparkyProfiles.planRewrites())
    assert(SparkyProfiles.fromName("PATCHED_ENGINE", " ") == SparkyProfiles.patchedEngine())
    intercept[IllegalArgumentException](SparkyProfiles.fromName("fastest", ""))
  }

  test("a component whose module is missing fails with the module's name") {
    // sparky-core's tests do not have sparky-delta-lake on the classpath
    val e = intercept[IllegalStateException](SparkyProfiles.planRewrites(SparkyComponents.DELTA_LAKE))
    assert(e.getMessage.contains("sparky-delta-lake"), e.getMessage)
  }

  test("spark.sql.extensions lists are concatenated, other keys overridden") {
    val merged = SparkConfGroups.merge(
      Map("spark.sql.extensions" -> "a,b", "k" -> "1"),
      Map("spark.sql.extensions" -> "b,c", "k" -> "2"))
    assert(merged == Map("spark.sql.extensions" -> "a,b,c", "k" -> "2"))
  }

  test("the builder takes a stock builder's calls: swapping the class name is the whole change") {
    // compiles like SparkSession.builder()...; getOrCreate is left out (one SparkContext per JVM)
    val builder: SparkySession.Builder = SparkySession.builder()
      .master("local[*]")
      .appName("tests")
      .config("spark.sql.shuffle.partitions", 4)
      .config("spark.sql.ansi.enabled", true)
      .config("spark.memory.fraction", 0.5)
      .config(new org.apache.spark.SparkConf().set("spark.ui.enabled", "false"))
    assert(builder != null)
  }

  test("the Java API compiles and builds the same profiles") {
    assert(JavaApiUsage.planRewritesProfile() == SparkyProfiles.planRewrites())
    assert(JavaApiUsage.withoutCodegen().groupNames == SparkyProfiles.singleNodeConfig().without("codegen").groupNames)
  }
}
