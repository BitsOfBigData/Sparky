package com.bitsofbigdata.sparky

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.scalatest.funsuite.AnyFunSuite

/**
 * Production-style session creation (no master, no config, no Sparky API) with the profile given
 * only as `spark.*` system properties, i.e. what `-D` options from `Profile.javaOptions` do.
 * Runs in a JVM of its own (build.sbt), so no SparkContext exists before.
 */
class AutoActivationSpec extends AnyFunSuite {

  private val profile = SparkyProfiles.planRewrites()

  private lazy val spark: SparkSession = {
    profile.javaOptions.foreach { o =>
      val Array(k, v) = o.stripPrefix("-D").split("=", 2)
      sys.props(k) = v
    }
    SparkSession.builder().appName("production-code").getOrCreate()
  }
  private lazy val stats: JobStats = JobStats.attach(spark.sparkContext)

  test("javaOptions are -D options for every setting of the profile") {
    assert(profile.javaOptions.size == profile.settings.size)
    assert(profile.javaOptions.contains(s"-D${SparkyConf.Profile}=planRewrites"))
    assert(profile.javaOptions.forall(_.startsWith("-Dspark.")))
  }

  test("an unchanged SparkSession.builder().getOrCreate() runs the profile") {
    assert(SparkyExtensions.isInstalled(spark))
    assert(profile.isActiveIn(spark))
    assert(SparkySession.profileOf(spark).contains(profile))
    assert(spark.sparkContext.master == "local[1]")
    assert(spark.conf.get("spark.sql.shuffle.partitions") == "1")
    assert(spark.conf.get("spark.sql.adaptive.enabled") == "false")
  }

  test("a join with an aggregation runs as one job with one stage") {
    val s = spark
    import s.implicits._
    val readings = Seq((1, 10.0), (2, 20.0), (1, 30.0), (3, 5.0)).toDF("device", "value")
    val devices = Seq((1, "a"), (2, "b"), (3, "a")).toDF("device", "site")
    val (rows, counts) = stats.measure {
      readings.join(devices, "device").groupBy("site").agg(sum("value").as("total")).orderBy("site").collect()
    }
    assert(rows.map(r => (r.getString(0), r.getDouble(1))).toSeq == Seq(("a", 45.0), ("b", 20.0)))
    assert(counts.jobs == 1 && counts.stages == 1, counts.toString)
  }

  test("misconfiguration (profile not applied) is reported, and fails in strict mode") {
    val s = spark
    import s.implicits._
    // a def: QueryExecution caches planning failures, so every action needs a fresh DataFrame
    def df = Seq((1, 1.0), (2, 2.0)).toDF("k", "v").groupBy("k").count()
    spark.conf.set("spark.sql.shuffle.partitions", "3")
    try {
      spark.conf.set(SparkyConf.Strict, "true")
      val e = intercept[IllegalStateException](df.collect())
      assert(e.getMessage.contains("spark.sql.shuffle.partitions=3"), e.getMessage)
      spark.conf.unset(SparkyConf.Strict)

      assert(df.collect().length == 2)
      assert(SparkyGuard.recentEvents.exists(_.contains("the profile's settings are not")), SparkyGuard.recentEvents)
    } finally {
      spark.conf.unset(SparkyConf.Strict)
      spark.conf.set("spark.sql.shuffle.partitions", "1")
    }
  }
}
