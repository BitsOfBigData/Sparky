package com.bitsofbigdata.sparky.all

import com.bitsofbigdata.sparky.{ComponentSupport, ProfileLevel, SparkyComponents, SparkyProfiles, SparkySession}
import com.bitsofbigdata.sparky.delta.DeltaConfGroups
import com.bitsofbigdata.sparky.iceberg.IcebergConfGroups
import org.scalatest.funsuite.AnyFunSuite

/**
 * Verifies the `sparky-all` aggregator module (all 5 modules on the classpath together) and
 * `AUTO_DETECT` behavior when Delta Lake, Iceberg, and Kafka are all present simultaneously.
 */
class AutoDetectSpec extends AnyFunSuite {

  test("sparky-all puts every Sparky ComponentSupport on the classpath") {
    assert(ComponentSupport.isAvailable(SparkyComponents.DELTA_LAKE))
    assert(ComponentSupport.isAvailable(SparkyComponents.ICEBERG))
    assert(ComponentSupport.isAvailable(SparkyComponents.KAFKA))
    assert(ComponentSupport.isRuntimeAvailable(SparkyComponents.DELTA_LAKE))
    assert(ComponentSupport.isRuntimeAvailable(SparkyComponents.ICEBERG))
    assert(ComponentSupport.isRuntimeAvailable(SparkyComponents.KAFKA))
  }

  test("AUTO_DETECT reports catalog conflict when both Delta and Iceberg are present, keeps Kafka, and suggests both configs") {
    val detected = ComponentSupport.autoDetect()
    assert(detected.hasConflict)
    assert(detected.conflictingCatalogs == Seq(SparkyComponents.DELTA_LAKE, SparkyComponents.ICEBERG))
    assert(detected.components == Seq(SparkyComponents.KAFKA))

    val profile = SparkyProfiles.planRewrites()
    assert(profile.autoDetected)
    assert(profile.components == Seq(SparkyComponents.KAFKA))
    assert(profile.autoDetectConflicts == Seq(SparkyComponents.DELTA_LAKE, SparkyComponents.ICEBERG))

    val message = ComponentSupport.formatConflictMessage(ProfileLevel.PLAN_REWRITES, detected)
    assert(message.contains("both DELTA_LAKE and ICEBERG runtimes are on the classpath"), message)
    assert(message.contains(".profile(SparkyProfiles.planRewrites(SparkyComponents.KAFKA, SparkyComponents.DELTA_LAKE))"), message)
    assert(message.contains(".profile(SparkyProfiles.planRewrites(SparkyComponents.KAFKA, SparkyComponents.ICEBERG))"), message)
  }

  test("AUTO_DETECT disambiguates catalog conflict from user's explicit Spark configs") {
    val withDelta = ComponentSupport.autoDetect(Map("spark.sql.catalog.spark_catalog" -> DeltaConfGroups.DeltaCatalog))
    assert(!withDelta.hasConflict)
    assert(withDelta.components == Seq(SparkyComponents.DELTA_LAKE, SparkyComponents.KAFKA))

    val withIceberg = ComponentSupport.autoDetect(Map("spark.sql.catalog.spark_catalog" -> IcebergConfGroups.IcebergSessionCatalog))
    assert(!withIceberg.hasConflict)
    assert(withIceberg.components == Seq(SparkyComponents.ICEBERG, SparkyComponents.KAFKA))

    val withNamedIceberg = ComponentSupport.autoDetect(Map("spark.sql.catalog.local" -> IcebergConfGroups.IcebergCatalog))
    assert(!withNamedIceberg.hasConflict)
    assert(withNamedIceberg.components == Seq(SparkyComponents.ICEBERG, SparkyComponents.KAFKA))
  }

  test("AUTO_DETECT can be combined with an explicit catalog component to also pick up orthogonal components") {
    val p = SparkyProfiles.planRewrites(SparkyComponents.AUTO_DETECT, SparkyComponents.DELTA_LAKE)
    assert(p.components == Seq(SparkyComponents.DELTA_LAKE, SparkyComponents.KAFKA))
    assert(p.autoDetectConflicts.isEmpty)

    val none = SparkyProfiles.planRewrites(SparkyComponents.NONE)
    assert(none.components.isEmpty)
    assert(!none.autoDetected)
  }

  test("one-liner SparkySession.builder() with existing Delta config auto-detects DELTA_LAKE and KAFKA") {
    val spark = SparkySession.builder()
      .appName("sparky-all-autodetect-test")
      .config("spark.sql.extensions", DeltaConfGroups.DeltaExtension)
      .config("spark.sql.catalog.spark_catalog", DeltaConfGroups.DeltaCatalog)
      .getOrCreate()

    val active = SparkySession.profileOf(spark).getOrElse(fail("expected active Sparky profile"))
    assert(active.level == ProfileLevel.PLAN_REWRITES)
    assert(active.components == Seq(SparkyComponents.DELTA_LAKE, SparkyComponents.KAFKA))
    assert(spark.conf.get("spark.databricks.delta.snapshotPartitions") == "1")
    assert(spark.conf.get("spark.sparky.kafka.fastOptions.enabled") == "true")
  }
}
