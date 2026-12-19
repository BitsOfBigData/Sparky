package com.bitsofbigdata.sparky

import org.scalatest.funsuite.AnyFunSuite

class CoreBugfixesSpec extends AnyFunSuite {

  test("patchedEngine().without(\"inline\") does not require InlineSparkContext") {
    val p = SparkyProfiles.patchedEngine().without("inline")
    assert(!p.needsInlineContext)
    assert(p.settings(SparkyConf.SingleStageEnabled) == "true")
    assert(!p.settings.contains(SparkyConf.InlineEnabled))
  }

  test("SparkyProfiles.fromName rejects null/empty profile and unknown components clearly") {
    intercept[IllegalArgumentException](SparkyProfiles.fromName("", ""))
    val err = intercept[IllegalArgumentException](SparkyProfiles.fromName("planRewrites", "UNKNOWN_COMP"))
    assert(err.getMessage.contains("UNKNOWN_COMP"))
  }

  test("Profile.plus replaces groups with the same name instead of duplicating") {
    val custom = ConfGroup("single-stage", Map(SparkyConf.SingleStageEnabled -> "false"))
    val updated = SparkyProfiles.planRewrites().plus(custom)
    assert(updated.groupNames.count(_ == "single-stage") == 1)
    assert(updated.settings(SparkyConf.SingleStageEnabled) == "false")
  }

  test("stock profile has no core tuning groups and does not require InlineSparkContext") {
    val p = SparkyProfiles.stock(SparkyComponents.NONE)
    assert(p.level == ProfileLevel.STOCK)
    assert(p.name == "stock")
    assert(p.groups.isEmpty)
    assert(!p.needsInlineContext)
    assert(p.settings(SparkyConf.Profile) == "stock")
  }

  test("envConfigured reads -Dsparky.profile, preserves components, ignores missing groups in without, and rejects unknown names") {
    val prev = sys.props.get(SparkyProfiles.ProfileProperty)
    try {
      sys.props.remove(SparkyProfiles.ProfileProperty)
      val defP = SparkyProfiles.envConfigured(SparkyProfiles.patchedEngine(SparkyComponents.NONE))
      assert(defP.level == ProfileLevel.PATCHED_ENGINE)
      assert(defP.envConfigured && defP.sourceDescription == "default")

      sys.props(SparkyProfiles.ProfileProperty) = "singleNodeConfig"
      val envP = SparkyProfiles.envConfigured(SparkyProfiles.patchedEngine(SparkyComponents.NONE))
      assert(envP.level == ProfileLevel.SINGLE_NODE_CONFIG)
      assert(envP.components.isEmpty)
      assert(envP.envConfigured && envP.sourceDescription == s"-D${SparkyProfiles.ProfileProperty}")
      // without on envConfigured ignores groups absent from the chosen level
      val dropped = envP.without("inline", "codegen")
      assert(!dropped.groupNames.contains("codegen"))

      sys.props(SparkyProfiles.ProfileProperty) = "stock"
      val stockP = SparkyProfiles.envConfigured(SparkyProfiles.patchedEngine(SparkyComponents.NONE).without("inline"))
      assert(stockP.level == ProfileLevel.STOCK)
      assert(stockP.groups.isEmpty)

      sys.props(SparkyProfiles.ProfileProperty) = "notAProfile"
      val err = intercept[IllegalArgumentException](SparkyProfiles.envConfigured())
      assert(err.getMessage.contains("stock") && err.getMessage.contains("patchedEngine"), err.getMessage)
    } finally {
      prev match {
        case Some(v) => sys.props(SparkyProfiles.ProfileProperty) = v
        case None    => sys.props.remove(SparkyProfiles.ProfileProperty)
      }
    }
  }
}
