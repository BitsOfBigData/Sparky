package com.bitsofbigdata.sparky.delta

import java.nio.file.Files

import com.bitsofbigdata.sparky.{SparkyComponents, SparkyProfiles, SparkySession}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.SparkyDeltaLogCache
import org.scalatest.funsuite.AnyFunSuite

/** Runs in its own JVM: Delta sizes its table cache once, when the first table is opened. */
class DeltaTableCacheSpec extends AnyFunSuite {

  test("the limit is 10 tables per processor, at least 100") {
    assert(Seq(1, 4, 8, 10, 16, 32).map(DeltaConfGroups.tableCacheSize) == Seq(100, 100, 100, 100, 160, 320))
    val expected = DeltaConfGroups.tableCacheSize(Runtime.getRuntime.availableProcessors()).toString
    for (p <- Seq(SparkyProfiles.singleNodeConfig(SparkyComponents.DELTA_LAKE),
        SparkyProfiles.planRewrites(SparkyComponents.DELTA_LAKE), SparkyProfiles.patchedEngine(SparkyComponents.DELTA_LAKE)))
      assert(p.settings("spark.databricks.delta.delta.log.cacheSize") == expected)
  }

  test("a user's limit wins; tables dropped from the cache still read and append correctly") {
    val limit = 5
    val spark: SparkSession = SparkySession.builder()
      .profile(SparkyProfiles.planRewrites(SparkyComponents.DELTA_LAKE))
      .config("spark.databricks.delta.delta.log.cacheSize", limit.toString)
      .getOrCreate()
    try {
      val s = spark
      import s.implicits._
      val root = Files.createTempDirectory("sparky-delta-cache")
      val paths = (1 to 3 * limit).map(i => root.resolve(s"t$i").toString)
      paths.zipWithIndex.foreach { case (p, i) => Seq(i).toDF("id").write.format("delta").save(p) }
      assert(SparkyDeltaLogCache.size <= limit)
      paths.zipWithIndex.foreach { case (p, i) => Seq(i + 100).toDF("id").write.format("delta").mode("append").save(p) }
      paths.zipWithIndex.foreach { case (p, i) =>
        assert(spark.read.format("delta").load(p).as[Int].collect().toSet == Set(i, i + 100))
      }
      assert(SparkyDeltaLogCache.size <= limit)
    } finally spark.stop()
  }
}
