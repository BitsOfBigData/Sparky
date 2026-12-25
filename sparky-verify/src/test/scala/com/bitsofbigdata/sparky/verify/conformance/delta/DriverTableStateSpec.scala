package com.bitsofbigdata.sparky.verify.conformance.delta

import com.bitsofbigdata.sparky.ProfileLevel
import com.bitsofbigdata.sparky.verify.conformance.Mode
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.sparky.{DriverStateFileIndex, DriverTableState}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.functions._

/**
 * N2: the driver-side table state equals Delta's own snapshot state after every kind of change,
 * and plain reads use it (no state-reconstruction job) while the fallbacks keep Delta's index.
 */
class DriverTableStateSpec extends DeltaDualModeSuite {

  override protected def requiredLevel: ProfileLevel = ProfileLevel.PATCHED_ENGINE

  /** Driver state vs `Snapshot` (state reconstruction) for the table's latest version. */
  private def assertSameState(path: String): DriverTableState = {
    val snapshot = DeltaLog.forTable(spark, path).update()
    val state = DriverTableState.of(snapshot).getOrElse(fail(s"no driver state for version ${snapshot.version}"))
    assert(state.version == snapshot.version)
    assert(state.files.map(_.path).sorted == snapshot.allFiles.collect().map(_.path).toSeq.sorted)
    assert(state.files.toSet == snapshot.allFiles.collect().toSet)
    assert(state.setTransactions.toSet == snapshot.setTransactions.toSet)
    assert(state.metadata == snapshot.metadata)
    assert(state.protocol == snapshot.protocol)
    assert(state.numOfFiles == snapshot.numOfFiles && state.sizeInBytes == snapshot.sizeInBytes)
    state
  }

  private def usesNanoIndex(df: DataFrame): Boolean =
    df.queryExecution.optimizedPlan.collectFirst {
      case lr: LogicalRelation if lr.relation.isInstanceOf[HadoopFsRelation] &&
          lr.relation.asInstanceOf[HadoopFsRelation].location.isInstanceOf[DriverStateFileIndex] => true
    }.isDefined

  test("driver state equals Delta's snapshot state through appends, overwrite, DML, OPTIMIZE and txn ids") {
    env.withMode(spark, Mode.Profile) {
      val s = spark
      import s.implicits._
      val path = newPath("state")
      (1 to 5).map(i => (i, s"v$i", i % 2)).toDF("id", "v", "p").write.format("delta").partitionBy("p").save(path)
      assertSameState(path)
      Seq((6, "v6", 0)).toDF("id", "v", "p").write.format("delta").mode("append").save(path)
      assertSameState(path)
      table(path).update(col("id") === 2, Map("v" -> lit("two")))
      assertSameState(path)
      table(path).delete(col("id") === 3)
      assertSameState(path)
      table(path).as("t").merge(Seq((1, "one", 1), (7, "v7", 1)).toDF("id", "v", "p").as("s"), "t.id = s.id")
        .whenMatched().updateAll().whenNotMatched().insertAll().execute()
      assertSameState(path)
      spark.conf.set("spark.databricks.delta.write.txnAppId", "app")
      spark.conf.set("spark.databricks.delta.write.txnVersion", "3")
      try Seq((8, "v8", 0)).toDF("id", "v", "p").write.format("delta").mode("append").save(path)
      finally {
        spark.conf.unset("spark.databricks.delta.write.txnAppId")
        spark.conf.unset("spark.databricks.delta.write.txnVersion")
      }
      assert(assertSameState(path).transactions == Map("app" -> 3L))
      spark.sql(s"OPTIMIZE delta.`$path`").collect()
      assertSameState(path)
      Seq((9, "v9", 1)).toDF("id", "v", "p").write.format("delta").mode("overwrite").save(path)
      assertSameState(path)
      Seq((10, "v10", 1, 1.5)).toDF("id", "v", "p", "extra").write.format("delta").mode("append")
        .option("mergeSchema", "true").save(path)
      assert(assertSameState(path).metadata.schema.fieldNames.contains("extra"))
    }
  }

  dualTest("plain reads use the driver state in nano mode, with Spark's results") {
    val s = spark
    import s.implicits._
    val path = newPath("read")
    (1 to 6).map(i => (i, s"v$i", i % 3)).toDF("id", "v", "p").write.format("delta").partitionBy("p").save(path)
    Seq((7, "v7", 1)).toDF("id", "v", "p").write.format("delta").mode("append").save(path)
    val df = delta(path).where(col("p") === 1 && col("id") > 1).select("id", "v")
    assert(usesNanoIndex(df) == patchedEngine)
    val (rows, counts) = stats.measure(intStrings(df))
    assert(rows == Seq((4, "v4"), (7, "v7")))
    if (patchedEngine) {
      assert(counts.jobs == 1, s"only the scan itself, no state reconstruction: $counts")
      assert(delta(path).count() == 7)
      assert(intStrings(spark.sql(s"SELECT id, v FROM delta.`$path` WHERE p = 0")) == Seq((3, "v3"), (6, "v6")))
    }
  }

  dualTest("fallbacks keep Delta's own index: time travel, checkpoints, deletion vectors, column mapping") {
    val s = spark
    import s.implicits._
    val tt = newPath("tt")
    Seq(1, 2).toDF("id").write.format("delta").save(tt)
    Seq(3).toDF("id").write.format("delta").mode("append").save(tt)
    val v0 = spark.read.format("delta").option("versionAsOf", 0).load(tt)
    assert(!usesNanoIndex(v0) && v0.count() == 2)

    val cp = newPath("cp")
    Seq(1).toDF("id").write.format("delta").option("delta.checkpointInterval", "1").save(cp)
    Seq(2).toDF("id").write.format("delta").mode("append").save(cp)
    assert(DriverTableState.of(DeltaLog.forTable(spark, cp).update()).isEmpty, "log segment with a checkpoint")
    assert(!usesNanoIndex(delta(cp)) && delta(cp).count() == 2)

    val dv = newPath("dv")
    (1 to 4).toDF("id").repartition(1).write.format("delta").option("delta.enableDeletionVectors", "true").save(dv)
    table(dv).delete(col("id") === 2)
    assert(!usesNanoIndex(delta(dv)))
    assert(delta(dv).collect().map(_.getInt(0)).sorted.toSeq == Seq(1, 3, 4))

    val cm = newPath("cm")
    Seq((1, "a")).toDF("id", "v").write.format("delta").option("delta.columnMapping.mode", "name").save(cm)
    assert(!usesNanoIndex(delta(cm)) && delta(cm).count() == 1)
  }
}
