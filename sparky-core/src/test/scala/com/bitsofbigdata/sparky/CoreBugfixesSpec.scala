package com.bitsofbigdata.sparky

import org.scalatest.funsuite.AnyFunSuite

class CoreBugfixesSpec extends AnyFunSuite {

  test("patchedEngine().without(\"inline\") is allowed by Profile.javaOptions and does not require InlineSparkContext") {
    val p = SparkyProfiles.patchedEngine().without("inline")
    assert(!p.needsInlineContext)
    assert(p.javaOptions.exists(_.startsWith("-Dspark.sparky.singleStage.enabled=true")))
    assert(!p.javaOptions.exists(_.contains("spark.sparky.inline.enabled=true")))
  }

  test("Profile.javaOptions rejects profiles that require InlineSparkContext") {
    val err = intercept[IllegalArgumentException](SparkyProfiles.patchedEngine().javaOptions)
    assert(err.getMessage.contains("SparkySession.builder()"))
  }

  test("PrintJavaOptions rejects unknown flags and missing flag values") {
    intercept[IllegalArgumentException](PrintJavaOptions.main(Array("--profil", "planRewrites")))
    intercept[IllegalArgumentException](PrintJavaOptions.main(Array("--profile")))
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
}
