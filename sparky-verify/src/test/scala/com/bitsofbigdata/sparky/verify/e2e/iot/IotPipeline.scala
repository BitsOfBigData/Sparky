package com.bitsofbigdata.sparky.verify.e2e.iot

import java.time.LocalDate

import io.delta.tables.DeltaTable
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

/** Table locations of one pipeline instance (local directory or `s3a://` prefix). */
final case class IotPaths(base: String) {
  val devices: String     = s"$base/devices"
  val readings: String    = s"$base/readings"
  val aggregates: String  = s"$base/readings-daily"
  val deviceStats: String = s"$base/device-stats"
  val statsCheckpoint: String = s"$base/_checkpoints/device-stats"
}

/**
 * The IoT pipeline of the tiny PoC, with JSON landing files instead of Kafka topics:
 *
 *  1. meters: device registrations/updates (latest per device by `seq`) MERGEd into `devices`;
 *  2. readings: raw readings joined with `devices`, appended to `readings`;
 *  3. aggregates: daily averages of the last `days` days before `asOf`, overwriting `readings-daily`;
 *  4. device stats (streaming): `readings` as a Delta stream, each micro-batch aggregated per device
 *     and MERGEd (counting upsert) into `device-stats`, idempotent through txnAppId/txnVersion.
 */
object IotPipeline {

  val metersSchema: String   = "device_id STRING, site STRING, active BOOLEAN, seq BIGINT"
  val readingsSchema: String = "device_id STRING, value DOUBLE, ts BIGINT"

  def runMeters(spark: SparkSession, landingDir: String, paths: IotPaths): Unit = {
    val latest = spark.read.schema(metersSchema).json(landingDir)
      .withColumn("rank", row_number().over(Window.partitionBy("device_id").orderBy(col("seq").desc)))
      .filter(col("rank") === 1)
      .select("device_id", "site", "active")

    DeltaTable.createIfNotExists(spark).location(paths.devices)
      .addColumn("device_id", "STRING").addColumn("site", "STRING").addColumn("active", "BOOLEAN")
      .execute()

    DeltaTable.forPath(spark, paths.devices).as("t")
      .merge(latest.as("s"), "t.device_id = s.device_id")
      .whenMatched().updateAll()
      .whenNotMatched().insertAll()
      .execute()
  }

  def runReadings(spark: SparkSession, landingDir: String, paths: IotPaths): Unit = {
    val readings = spark.read.schema(readingsSchema).json(landingDir)
      .withColumn("ts", timestamp_millis(col("ts")))
    val devices = spark.read.format("delta").load(paths.devices)
    readings.join(devices, Seq("device_id"), "inner")
      .write.format("delta").mode("append").save(paths.readings)
  }

  def runAggregates(spark: SparkSession, paths: IotPaths, asOf: LocalDate, days: Int): Unit = {
    val readings = spark.read.format("delta").load(paths.readings)
    readings
      .filter(to_date(col("ts")) >= lit(asOf.minusDays(days)) && to_date(col("ts")) < lit(asOf))
      .groupBy(col("device_id"), col("site"), to_date(col("ts")).as("day"))
      .agg(round(avg(col("value")), 6).as("avg_value"), count(lit(1)).as("num_readings"))
      .write.format("delta").mode("overwrite").save(paths.aggregates)
  }

  /** Processes all new `readings` into `device-stats` (one AvailableNow run). */
  def runDeviceStats(spark: SparkSession, paths: IotPaths): Unit = {
    DeltaTable.createIfNotExists(spark).location(paths.deviceStats)
      .addColumn("device_id", "STRING").addColumn("n", "BIGINT").addColumn("total", "DOUBLE")
      .addColumn("last_ts", "TIMESTAMP")
      .execute()
    val appId = s"device-stats:${paths.deviceStats}"

    val q = spark.readStream.format("delta").load(paths.readings).writeStream
      .option("checkpointLocation", paths.statsCheckpoint)
      .trigger(Trigger.AvailableNow())
      .foreachBatch { (batch: DataFrame, batchId: Long) =>
        val session = batch.sparkSession // the query's own session: txn settings must go there
        session.conf.set("spark.databricks.delta.write.txnAppId", appId)
        session.conf.set("spark.databricks.delta.write.txnVersion", batchId.toString)
        try {
          val perDevice = batch.groupBy("device_id")
            .agg(count(lit(1)).as("n"), sum("value").as("total"), max("ts").as("last_ts"))
          DeltaTable.forPath(session, paths.deviceStats).as("t")
            .merge(perDevice.as("s"), "t.device_id = s.device_id")
            .whenMatched().updateExpr(Map(
              "n" -> "t.n + s.n", "total" -> "t.total + s.total", "last_ts" -> "greatest(t.last_ts, s.last_ts)"))
            .whenNotMatched().insertAll()
            .execute()
        } finally {
          session.conf.unset("spark.databricks.delta.write.txnAppId")
          session.conf.unset("spark.databricks.delta.write.txnVersion")
        }
        ()
      }
      .start()
    q.awaitTermination()
    q.exception.foreach(e => throw e)
  }
}
