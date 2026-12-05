package com.bitsofbigdata.sparky.iothub

import java.sql.Timestamp
import java.time.Instant

import io.delta.tables.DeltaTable
import org.apache.spark.sql.{Column, DataFrame, Dataset, Encoders, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/** What one micro-batch did (also handy for tests and logs). */
final case class BatchReport(
    batchId: Long,
    meters: Long,
    readings: Long,
    rejected: Long,
    /** Valid readings not newer than their meter's last reading. */
    lateReadings: Long,
    /** True when readings were loaded from Delta (only if the batch had late readings). */
    historyLoaded: Boolean,
    /** Readings sent to Kafka and appended to Delta: new ones plus changed ones. */
    published: Long,
    newReadings: Long,
    changedReadings: Long,
    /** Readings equal to their current version in Delta (dropped). */
    duplicates: Long) {

  /** One log line, e.g. `batch 3: 1 meters, 5 readings (1 rejected, 2 late, history loaded) -> 3 published (2 new, 1 changed), 1 duplicates`. */
  def summary: String = {
    val details = Seq(
      Some(s"$rejected rejected").filter(_ => rejected > 0),
      Some(s"$lateReadings late").filter(_ => lateReadings > 0),
      Some("history loaded").filter(_ => historyLoaded)).flatten
    val readingPart = s"$readings readings" + (if (details.isEmpty) "" else details.mkString(" (", ", ", ")"))
    s"batch $batchId: $meters meters, $readingPart -> $published published ($newReadings new, $changedReadings changed), $duplicates duplicates"
  }
}

/**
 * The work of one micro-batch of the unioned stream:
 *
 *  1. meters -> MERGE into `meters` by `meterNumber` (newest `updatedAt` of the batch; older updates ignored);
 *  2. readings normalized ([[ReadingValidation.normalize]]; one that throws goes to the error topic,
 *     [[ErrorReporter]]) and joined with the meter details from `meters`;
 *  3. validation ([[ReadingValidation]]); rejected readings and malformed messages -> `rejected`;
 *  4. `last_reading` joined: readings not newer than their meter's last reading are late;
 *  5. only if there are late readings: the meters' readings in `[oldest reading of the batch, now()]`
 *     are loaded from `readings`, the current version of each being the newest `ingressTimestamp`;
 *  6. deduplication: within the batch the newest `ingressTimestamp` wins, then readings equal to
 *     their current version are dropped;
 *  7. the rest (new and changed readings) go to Kafka with `currentVersion` and `previousVersion`,
 *     are appended to `readings`, and `last_reading` is updated with MERGE.
 *
 * Kafka is written before Delta: if the batch is replayed after a failure, readings already in
 * Delta are duplicates and not sent again, readings not yet in Delta are sent again (at least
 * once, same versions). Delta writes are idempotent per batch (txnAppId/txnVersion).
 */
final class BatchProcessor(config: IotHubConfig) {
  import BatchProcessor._

  private val errors = new ErrorReporter(config.errorsTopic, config.errorProducerFactory)

  def process(batch: Dataset[IotMessage], batchId: Long): BatchReport = {
    val spark = batch.sparkSession
    val now = Instant.now(config.clock)
    batch.persist()
    try {
      if (batch.isEmpty) return BatchReport(batchId, 0, 0, 0, 0, historyLoaded = false, 0, 0, 0, 0)

      val meters = batch.flatMap(meterOf)(Encoders.product[MeterMessage])
      // A reading whose typed step throws goes to the error topic instead of failing the batch.
      val readings = batch.mapPartitions(errors.flatMap(normalizedReadingOf))(Encoders.product[ReadingMessage])
      val malformed = batch.flatMap(malformedOf)(Encoders.product[MalformedMessage])

      val meterCount = upsertMeters(spark, meters, batchId)

      // 2. enrichment + 3. validation
      val meterDetails = spark.read.format("delta").load(config.metersPath)
        .select(col("meterNumber"), col("deviceId"), col("location"), col("meterType"), lit(true).as("meterKnown"))
      val enriched = readings.toDF()
        .join(meterDetails, Seq("meterNumber"), "left")
        .withColumn("meterKnown", coalesce(col("meterKnown"), lit(false)))
      val validated = ReadingValidation.withRejectionReason(enriched,
        ReadingValidation.rules(now.plus(config.maxClockSkew))).persist()
      try {
        val readingCount = validated.count()
        val invalid = validated.where(col(ReadingValidation.ReasonColumn).isNotNull)
        val rejectedCount = writeRejected(spark, malformed, invalid, batchId)

        // 6a. within the batch: newest ingress wins
        val valid = latestPer(validated.where(col(ReadingValidation.ReasonColumn).isNull),
          Seq("meterNumber", "readingTimestamp"), Seq(col("ingressTimestamp").desc, col("offset").desc))
          .drop(ReadingValidation.ReasonColumn, "meterKnown", "topic", "partition", "offset")
          .persist()
        try publishChanges(spark, valid, now, batchId) match {
          case (late, historyLoaded, counts) =>
            BatchReport(batchId, meterCount, readingCount, rejectedCount, late, historyLoaded,
              counts.published, counts.created, counts.changed, counts.duplicates)
        } finally valid.unpersist()
      } finally validated.unpersist()
    } finally batch.unpersist()
  }

  private def upsertMeters(spark: SparkSession, meters: Dataset[MeterMessage], batchId: Long): Long = {
    val latest = latestPer(meters.toDF(), Seq("meterNumber"),
      Seq(col("updatedAt").desc, col("ingressTimestamp").desc, col("offset").desc))
      .select(Tables.meters.fieldNames.map(col).toIndexedSeq: _*)
      .persist()
    try {
      val count = latest.count()
      if (count > 0) idempotent(spark, "meters", batchId) {
        DeltaTable.forPath(spark, config.metersPath).as("t")
          .merge(latest.as("s"), "t.meterNumber = s.meterNumber")
          .whenMatched("s.updatedAt >= t.updatedAt").updateAll()
          .whenNotMatched().insertAll()
          .execute()
      }
      count
    } finally latest.unpersist()
  }

  private def writeRejected(spark: SparkSession, malformed: Dataset[MalformedMessage], invalid: DataFrame, batchId: Long): Long = {
    val rows = malformed.toDF().select(col("topic"), col("payload"), col("reason"), col("ingressTimestamp"))
      .unionByName(invalid.select(
        col("topic"),
        to_json(struct(col("meterNumber"), col("readingTimestamp"), col("value"), col("unit"))).as("payload"),
        col(ReadingValidation.ReasonColumn).as("reason"),
        col("ingressTimestamp")))
      .withColumn("batchId", lit(batchId))
      .persist()
    try {
      val count = rows.count()
      if (count > 0) rows.write.format("delta").mode("append")
        .option("txnAppId", s"${config.appId}-rejected").option("txnVersion", batchId)
        .save(config.rejectedPath)
      count
    } finally rows.unpersist()
  }

  /** Steps 4-7 for valid, within-batch deduplicated readings. Returns (late readings, history loaded, counts). */
  private def publishChanges(spark: SparkSession, valid: DataFrame, now: Instant, batchId: Long): (Long, Boolean, Counts) = {
    val last = spark.read.format("delta").load(config.lastReadingPath)
      .select(col("meterNumber"), col("readingTimestamp").as("lastReadingTimestamp"))
    val late = valid.join(last, Seq("meterNumber"))
      .where(col("readingTimestamp") <= col("lastReadingTimestamp"))
      .count()

    val previous: DataFrame =
      if (late == 0) emptyPrevious(spark)
      else {
        val oldest = valid.agg(min("readingTimestamp")).head().getTimestamp(0)
        val history = spark.read.format("delta").load(config.readingsPath)
          .where(col("readingTimestamp").between(lit(oldest), lit(Timestamp.from(now))))
          .join(broadcast(valid.select("meterNumber").distinct()), Seq("meterNumber"), "left_semi")
        latestPer(history, Seq("meterNumber", "readingTimestamp"), Seq(col("ingressTimestamp").desc, col("version").desc))
          .select(col("meterNumber"), col("readingTimestamp"),
            col("value").as("previousValue"), col("unit").as("previousUnit"),
            col("ingressTimestamp").as("previousIngressTimestamp"), col("version").as("previousVersion"))
      }

    // Materialized with its lineage cut: appending to `readings` below would otherwise make Spark
    // recompute a cached plan that reads `readings`, and the comparison would see its own output.
    val compared = valid.join(previous, Seq("meterNumber", "readingTimestamp"), "left")
      .withColumn("isNew", col("previousVersion").isNull)
      .withColumn("isChanged", !col("isNew") &&
        (!(col("value") <=> col("previousValue")) || !(col("unit") <=> col("previousUnit"))))
      .localCheckpoint(eager = true)
    try {
      val c = compared.agg(
        sum(when(col("isNew"), 1).otherwise(0)),
        sum(when(col("isChanged"), 1).otherwise(0)),
        sum(when(!col("isNew") && !col("isChanged"), 1).otherwise(0))).head()
      def at(i: Int) = if (c.isNullAt(i)) 0L else c.getLong(i)
      val counts = Counts(at(0), at(1), at(2))

      val changes = compared.where(col("isNew") || col("isChanged"))
        .withColumn("version", coalesce(col("previousVersion"), lit(0)) + 1)
      if (counts.published > 0) {
        sendToKafka(changes)
        changes.select(col("meterNumber"), col("readingTimestamp"), col("value"), col("unit"),
          col("ingressTimestamp"), col("version").cast(IntegerType), lit(batchId).as("batchId"))
          .write.format("delta").mode("append")
          .option("txnAppId", s"${config.appId}-readings").option("txnVersion", batchId)
          .save(config.readingsPath)
        updateLastReading(spark, changes, batchId)
      }
      (late, late > 0, counts)
    } finally compared.unpersist()
  }

  private def sendToKafka(changes: DataFrame): Unit = {
    def version(value: String, unit: String, ingress: String, version: String): Column =
      struct(col(value).as("value"), col(unit).as("unit"), col(ingress).as("ingressTimestamp"), col(version).as("version"))
    changes.select(
      col("meterNumber").as("key"),
      to_json(struct(
        col("meterNumber"),
        col("readingTimestamp"),
        struct(col("deviceId"), col("location"), col("meterType")).as("meter"),
        version("value", "unit", "ingressTimestamp", "version").as("currentVersion"),
        when(col("previousVersion").isNotNull,
          version("previousValue", "previousUnit", "previousIngressTimestamp", "previousVersion")).as("previousVersion")
      ), Map("ignoreNullFields" -> "false")).as("value"))
      .write.format("kafka")
      .option("kafka.bootstrap.servers", config.bootstrapServers)
      .option("topic", config.outputTopic)
      .save()
  }

  private def updateLastReading(spark: SparkSession, changes: DataFrame, batchId: Long): Unit = {
    val newest = latestPer(changes, Seq("meterNumber"), Seq(col("readingTimestamp").desc, col("version").desc))
      .select(Tables.lastReading.fieldNames.map(col).toIndexedSeq: _*)
      .withColumn("version", col("version").cast(IntegerType))
    idempotent(spark, "last-reading", batchId) {
      DeltaTable.forPath(spark, config.lastReadingPath).as("t")
        .merge(newest.as("s"), "t.meterNumber = s.meterNumber")
        .whenMatched("s.readingTimestamp > t.readingTimestamp OR " +
          "(s.readingTimestamp = t.readingTimestamp AND s.version > t.version)").updateAll()
        .whenNotMatched().insertAll()
        .execute()
    }
  }

  /** Delta skips the commit when this application already committed `batchId` for `table`. */
  private def idempotent[T](spark: SparkSession, table: String, batchId: Long)(write: => T): T = {
    spark.conf.set("spark.databricks.delta.write.txnAppId", s"${config.appId}-$table")
    spark.conf.set("spark.databricks.delta.write.txnVersion", batchId.toString)
    try write
    finally {
      spark.conf.unset("spark.databricks.delta.write.txnAppId")
      spark.conf.unset("spark.databricks.delta.write.txnVersion")
    }
  }
}

object BatchProcessor {

  private final case class Counts(created: Long, changed: Long, duplicates: Long) {
    def published: Long = created + changed
  }

  // In the companion object, so the closures do not capture the processor.
  private val meterOf: IotMessage => Iterator[MeterMessage] = {
    case m: MeterMessage => Iterator(m)
    case _               => Iterator.empty
  }
  private val normalizedReadingOf: IotMessage => Iterator[ReadingMessage] = {
    case r: ReadingMessage => Iterator(ReadingValidation.normalize(r))
    case _                 => Iterator.empty
  }
  private val malformedOf: IotMessage => Iterator[MalformedMessage] = {
    case m: MalformedMessage => Iterator(m)
    case _                   => Iterator.empty
  }

  /** The first row per `keys` in `order`. */
  def latestPer(df: DataFrame, keys: Seq[String], order: Seq[Column]): DataFrame =
    df.withColumn("_rn", row_number().over(Window.partitionBy(keys.map(col): _*).orderBy(order: _*)))
      .where(col("_rn") === 1)
      .drop("_rn")

  private val previousSchema = StructType(Seq(
    StructField("meterNumber", StringType),
    StructField("readingTimestamp", TimestampType),
    StructField("previousValue", DoubleType),
    StructField("previousUnit", StringType),
    StructField("previousIngressTimestamp", TimestampType),
    StructField("previousVersion", IntegerType)))

  private def emptyPrevious(spark: SparkSession): DataFrame =
    spark.createDataFrame(spark.sparkContext.emptyRDD[org.apache.spark.sql.Row], previousSchema)
}
