package com.bitsofbigdata.sparky

import org.scalatest.funsuite.AnyFunSuite

/** Profile composition, without a SparkSession. */
class ProfilesSpec extends AnyFunSuite {

  test("every level contains the previous one") {
    val levels = Seq(
      SparkyProfiles.stock(),
      SparkyProfiles.singleNodeConfig(),
      SparkyProfiles.planRewrites(),
      SparkyProfiles.patchedEngine())
    levels.sliding(2).foreach { case Seq(lower, higher) =>
      assert(lower.groupNames.forall(higher.groupNames.contains), s"$lower not in $higher")
    }
    assert(levels.map(_.name) == Seq("stock", "singleNodeConfig", "planRewrites", "patchedEngine"))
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
    assert(SparkyProfiles.fromName("stock", "") == SparkyProfiles.stock())
    assert(SparkyProfiles.fromName("planRewrites", "") == SparkyProfiles.planRewrites())
    assert(SparkyProfiles.fromName("PATCHED_ENGINE", " ") == SparkyProfiles.patchedEngine())
    val err = intercept[IllegalArgumentException](SparkyProfiles.fromName("fastest", ""))
    assert(err.getMessage.contains("stock"), err.getMessage)
    assert(err.getMessage.contains("singleNodeConfig"), err.getMessage)
    assert(err.getMessage.contains("planRewrites"), err.getMessage)
    assert(err.getMessage.contains("patchedEngine"), err.getMessage)
  }

  test("stock profile applies no core groups") {
    val s = SparkyProfiles.stock()
    assert(s.level == ProfileLevel.STOCK)
    assert(s.groupNames.isEmpty)
    assert(!s.settings.contains(SparkyConf.SingleStageEnabled))
    assert(!s.settings.contains(SparkyConf.FastRuleExecEnabled))
    assert(!s.settings.contains(SparkyConf.InlineEnabled))
  }

  test("envConfigured uses -Dsparky.profile when set, falls back to default, and ignores missing groups in .without") {
    val prev = sys.props.get(SparkyProfiles.ProfileProperty)
    try {
      sys.props.remove(SparkyProfiles.ProfileProperty)
      val defProf = SparkyProfiles.envConfigured(default = SparkyProfiles.patchedEngine(SparkyComponents.NONE))
      assert(defProf.level == ProfileLevel.PATCHED_ENGINE)
      assert(defProf.envConfigured)
      assert(defProf.sourceDescription == "default")
      assert(defProf.components.isEmpty && !defProf.autoDetected)

      sys.props.put(SparkyProfiles.ProfileProperty, "singleNodeConfig")
      val overridden = SparkyProfiles.envConfigured(default = SparkyProfiles.patchedEngine(SparkyComponents.NONE))
      assert(overridden.level == ProfileLevel.SINGLE_NODE_CONFIG)
      assert(overridden.sourceDescription == "-Dsparky.profile")
      assert(overridden.components.isEmpty && !overridden.autoDetected)
      // Dropping a higher-level group on an envConfigured profile does not throw when env chooses a lower level.
      val dropped = overridden.without("inline", "fast-rule-exec")
      assert(dropped.level == ProfileLevel.SINGLE_NODE_CONFIG)

      sys.props.put(SparkyProfiles.ProfileProperty, "stock")
      val stockOverridden = SparkyProfiles.envConfigured(default = SparkyProfiles.patchedEngine(SparkyComponents.NONE).without("inline"))
      assert(stockOverridden.level == ProfileLevel.STOCK)
      assert(stockOverridden.groupNames.isEmpty)

      sys.props.put(SparkyProfiles.ProfileProperty, "stock")
      val warn = SparkySession.fixedProfileEnvWarning(SparkyProfiles.patchedEngine(SparkyComponents.NONE))
      assert(warn.exists(w => w.contains("stock") && w.contains("patchedEngine") && w.contains("envConfigured")), warn)
      assert(SparkySession.fixedProfileEnvWarning(SparkyProfiles.stock(SparkyComponents.NONE)).isEmpty)
      assert(SparkySession.fixedProfileEnvWarning(SparkyProfiles.envConfigured(SparkyProfiles.patchedEngine(SparkyComponents.NONE))).isEmpty)

      sys.props.put(SparkyProfiles.ProfileProperty, "unknownLevel")
      val err = intercept[IllegalArgumentException](SparkyProfiles.envConfigured())
      assert(err.getMessage.contains("stock") && err.getMessage.contains("patchedEngine"), err.getMessage)
    } finally {
      prev match {
        case Some(v) => sys.props.put(SparkyProfiles.ProfileProperty, v)
        case None    => sys.props.remove(SparkyProfiles.ProfileProperty)
      }
    }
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

  test("NONE explicitly disables components and cannot be combined with others") {
    val p = SparkyProfiles.planRewrites(SparkyComponents.NONE)
    assert(p.components.isEmpty)
    assert(!p.autoDetected)
    assert(SparkyProfiles.fromName("planRewrites", "NONE") == p)
    intercept[IllegalArgumentException](SparkyProfiles.planRewrites(SparkyComponents.NONE, SparkyComponents.DELTA_LAKE))
  }

  test("AUTO_DETECT marks profile as auto-detected and formats conflict suggestions clearly") {
    val p = SparkyProfiles.planRewrites(SparkyComponents.AUTO_DETECT)
    assert(p.autoDetected)
    assert(p.components.isEmpty) // no optional Sparky modules on sparky-core's classpath

    val conflictWithKafka = AutoDetectResult(
      components = Seq(SparkyComponents.KAFKA),
      conflictingCatalogs = Seq(SparkyComponents.DELTA_LAKE, SparkyComponents.ICEBERG))
    val msg = ComponentSupport.formatConflictMessage(ProfileLevel.PLAN_REWRITES, conflictWithKafka)
    val lines = msg.linesIterator.toSeq
    assert(lines.size == 3, msg)
    assert(lines.head.contains("DELTA_LAKE") && lines.head.contains("ICEBERG"), lines.head)
    assert(lines(1).trim == ".profile(SparkyProfiles.planRewrites(SparkyComponents.KAFKA, SparkyComponents.DELTA_LAKE))", lines(1))
    assert(lines(2).trim == ".profile(SparkyProfiles.planRewrites(SparkyComponents.KAFKA, SparkyComponents.ICEBERG))", lines(2))

    val conflictOnly = AutoDetectResult(
      components = Nil,
      conflictingCatalogs = Seq(SparkyComponents.DELTA_LAKE, SparkyComponents.ICEBERG))
    val msgOnly = ComponentSupport.formatConflictMessage(ProfileLevel.PATCHED_ENGINE, conflictOnly)
    assert(msgOnly.contains(".profile(SparkyProfiles.patchedEngine(SparkyComponents.DELTA_LAKE))"), msgOnly)
    assert(msgOnly.contains(".profile(SparkyProfiles.patchedEngine(SparkyComponents.ICEBERG))"), msgOnly)
  }
}
