package com.bitsofbigdata.sparky.kafka

import java.nio.file.Files

import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import com.bitsofbigdata.sparky.internal.JavaCompat._

import com.bitsofbigdata.sparky.{KafkaBroker, SparkyComponents, SparkyExtensions, SparkyProfiles, SparkySession}
import org.apache.kafka.clients.admin.RecordsToDelete
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.{StringDeserializer, StringSerializer}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.streaming.StreamingRelationV2
import org.apache.spark.sql.streaming.Trigger
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/** Spark's `format("kafka")` on in-memory brokers (`InMemoryKafkaRule`) with `SparkyProfiles.stock()`. */
class SparkKafkaSpec extends AnyFunSuite with BeforeAndAfterAll {

  private lazy val spark: SparkSession = SparkySession.builder()
    .profile(SparkyProfiles.stock(SparkyComponents.NONE))
    .master("local[4]").appName("spark-kafka")
    .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2").getOrCreate()

  override protected def afterAll(): Unit = spark.stop()

  import SparkKafkaSpec._

  private def checkpoint(): String = Files.createTempDirectory("sparky-kafka-checkpoint").toString

  private def send(b: KafkaBroker, topic: String, kvs: (String, String)*): Unit = {
    val p = b.createProducer(new StringSerializer, new StringSerializer)
    kvs.foreach { case (k, v) => p.send(new ProducerRecord(topic, k, v)).get() }
    p.close()
  }

  private def values(b: KafkaBroker, topic: String): Seq[String] =
    b.records(topic, new StringDeserializer, new StringDeserializer).asScala.map(_.value).toSeq

  private def read(b: KafkaBroker, topic: String): DataFrame =
    spark.read.format("kafka").option("kafka.bootstrap.servers", b.bootstrapServers).option("subscribe", topic).load()

  test("batch write and batch read: keys, values, headers, partitions") {
    val b = SparkyExtensions.InMemoryKafka.newBroker(java.util.Map.of("num.partitions", "3"))
    try {
      import spark.implicits._
      Seq(("k1", "v1", 0), ("k2", "v2", 2), (null, "v3", 1)).toDF("key", "value", "partition")
        .selectExpr("key", "value", "partition", "array(named_struct('key', 'h', 'value', CAST('x' AS BINARY))) AS headers")
        .write.format("kafka").option("kafka.bootstrap.servers", b.bootstrapServers).option("topic", "out").save()
      assert(values(b, "out").sorted == Seq("v1", "v2", "v3"))

      val rows = spark.read.format("kafka").option("kafka.bootstrap.servers", b.bootstrapServers)
        .option("subscribe", "out").option("includeHeaders", "true").load()
        .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)", "partition", "offset", "headers[0].key")
        .collect().map(r => (Option(r.getString(0)), r.getString(1), r.getInt(2), r.getLong(3), r.getString(4))).toSet
      assert(rows == Set((Some("k1"), "v1", 0, 0L, "h"), (Some("k2"), "v2", 2, 0L, "h"), (None, "v3", 1, 0L, "h")))
    } finally b.close()
  }

  test("streaming read and write with AvailableNow; a restart continues from the checkpoint") {
    val b = SparkyExtensions.InMemoryKafka.newBroker()
    try {
      val cp = checkpoint()
      def run(): Unit = {
        val q = spark.readStream.format("kafka").option("kafka.bootstrap.servers", b.bootstrapServers)
          .option("subscribe", "in").option("startingOffsets", "earliest").load()
          .selectExpr("key", "upper(CAST(value AS STRING)) AS value")
          .writeStream.format("kafka").option("kafka.bootstrap.servers", b.bootstrapServers).option("topic", "out")
          .option("checkpointLocation", cp).trigger(Trigger.AvailableNow()).start()
        q.awaitTermination()
        q.exception.foreach(e => throw e)
      }
      send(b, "in", "a" -> "one", "b" -> "two")
      run()
      assert(values(b, "out") == Seq("ONE", "TWO"))
      send(b, "in", "c" -> "three")
      run()
      assert(values(b, "out") == Seq("ONE", "TWO", "THREE")) // only the new record; offsets from the checkpoint
    } finally b.close()
  }

  test("maxOffsetsPerTrigger is Spark's: AvailableNow splits the backlog into batches") {
    val b = SparkyExtensions.InMemoryKafka.newBroker()
    try {
      send(b, "in", (1 to 10).map(i => s"k$i" -> s"v$i"): _*)
      val q = spark.readStream.format("kafka").option("kafka.bootstrap.servers", b.bootstrapServers)
        .option("subscribe", "in").option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", "4").load()
        .writeStream.format("kafka").option("kafka.bootstrap.servers", b.bootstrapServers).option("topic", "out")
        .option("checkpointLocation", checkpoint()).trigger(Trigger.AvailableNow()).start()
      q.awaitTermination()
      assert(q.recentProgress.count(_.numInputRows > 0) == 3, q.recentProgress.map(_.numInputRows).toSeq)
      assert(values(b, "out") == (1 to 10).map(i => s"v$i"))
    } finally b.close()
  }

  test("failOnDataLoss: deleted records fail the query by default, are skipped with failOnDataLoss=false") {
    val b = SparkyExtensions.InMemoryKafka.newBroker()
    try {
      send(b, "in", (1 to 5).map(i => s"k$i" -> s"v$i"): _*)
      val cp = checkpoint()
      def run(failOnDataLoss: Boolean): Option[Throwable] = {
        val q = spark.readStream.format("kafka").option("kafka.bootstrap.servers", b.bootstrapServers)
          .option("subscribe", "in").option("startingOffsets", "earliest").option("failOnDataLoss", failOnDataLoss.toString).load()
          .writeStream.format("kafka").option("kafka.bootstrap.servers", b.bootstrapServers).option("topic", "out")
          .option("checkpointLocation", cp).trigger(Trigger.AvailableNow()).start()
        try q.awaitTermination() catch { case _: Exception => () }
        q.exception
      }
      assert(run(failOnDataLoss = true).isEmpty)
      send(b, "in", (6 to 9).map(i => s"k$i" -> s"v$i"): _*)
      b.createAdmin().deleteRecords(java.util.Map.of(new TopicPartition("in", 0), RecordsToDelete.beforeOffset(7))).all().get()
      assert(run(failOnDataLoss = true).exists(_.getMessage.contains("failOnDataLoss")))
      assert(run(failOnDataLoss = false).isEmpty)
      assert(values(b, "out") == Seq("v1", "v2", "v3", "v4", "v5", "v8", "v9"))
    } finally b.close()
  }

  test("real Kafka addresses are left to Spark's connector") {
    val real = spark.readStream.format("kafka").option("kafka.bootstrap.servers", "docker-host-kafka:9092").option("subscribe", "t").load()
    assert(tableOf(real).getClass.getName.endsWith("KafkaSourceProvider$KafkaTable"))
    val inMemory = spark.readStream.format("kafka").option("kafka.bootstrap.servers", "sparkykafka://default:9092").option("subscribe", "t").load()
    assert(tableOf(inMemory).getClass.getSimpleName == "InMemoryKafkaTable")
  }

  test("concurrent streaming queries, each on its own broker, share nothing") {
    val brokers = Seq.fill(3)(SparkyExtensions.InMemoryKafka.newBroker())
    try {
      brokers.zipWithIndex.foreach { case (b, i) => send(b, "in", (1 to 20).map(n => s"k$n" -> s"q$i-$n"): _*) }
      val queries = brokers.map { b =>
        Future {
          val q = spark.readStream.format("kafka").option("kafka.bootstrap.servers", b.bootstrapServers)
            .option("subscribe", "in").option("startingOffsets", "earliest").load()
            .writeStream.format("kafka").option("kafka.bootstrap.servers", b.bootstrapServers).option("topic", "out")
            .option("checkpointLocation", checkpoint()).trigger(Trigger.AvailableNow()).start()
          q.awaitTermination()
          q.exception.foreach(e => throw e)
        }
      }
      Await.result(Future.sequence(queries), 2.minutes)
      brokers.zipWithIndex.foreach { case (b, i) => assert(values(b, "out") == (1 to 20).map(n => s"q$i-$n"), b) }
      assert(read(brokers.head, "out").count() == 20)
    } finally brokers.foreach(_.close())
  }
}

object SparkKafkaSpec {
  def tableOf(df: DataFrame): AnyRef =
    df.queryExecution.analyzed.collectFirst { case r: StreamingRelationV2 => r.table }.get
}
