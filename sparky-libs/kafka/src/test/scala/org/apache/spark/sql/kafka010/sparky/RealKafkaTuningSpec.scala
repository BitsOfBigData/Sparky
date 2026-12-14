package org.apache.spark.sql.kafka010.sparky

import java.nio.file.Files

import com.bitsofbigdata.sparky.{ComponentSupport, SparkyComponents, SparkyExtensions, SparkyProfiles, SparkySession}
import com.bitsofbigdata.sparky.kafka.KafkaConfGroups
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.streaming.StreamingRelationV2
import org.apache.spark.sql.execution.datasources.SaveIntoDataSourceCommand
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.kafka010.KafkaSourceProvider
import org.scalatest.funsuite.AnyFunSuite

/**
 * Tests for `SparkyComponents.KAFKA` real-broker tuning (`KafkaConfGroups`, `RealKafkaOptions`,
 * `InMemoryKafkaRule` real-broker branches, and `AUTO_DETECT` of `KAFKA`).
 */
class RealKafkaTuningSpec extends AnyFunSuite {

  private lazy val spark: SparkSession =
    SparkySession.builder()
      .profile(SparkyProfiles.planRewrites(SparkyComponents.KAFKA))
      .appName("real-kafka-tuning-spec")
      .getOrCreate()

  test("KafkaSupport is registered through ServiceLoader and auto-detected when connector is present") {
    assert(ComponentSupport.isAvailable(SparkyComponents.KAFKA))
    assert(ComponentSupport.isRuntimeAvailable(SparkyComponents.KAFKA))
    val detected = ComponentSupport.autoDetect()
    assert(detected.components == Seq(SparkyComponents.KAFKA))
    assert(!detected.hasConflict)
  }

  test("profile levels wire semantics-preserving vs patchedEngine Kafka groups") {
    val sn = SparkyProfiles.singleNodeConfig(SparkyComponents.KAFKA)
    val pr = SparkyProfiles.planRewrites(SparkyComponents.KAFKA)
    val pe = SparkyProfiles.patchedEngine(SparkyComponents.KAFKA)

    for (p <- Seq(sn, pr)) {
      assert(p.groupNames.contains("kafka-pool-evictors"))
      assert(p.groupNames.contains("kafka-fast-options"))
      assert(!p.groupNames.contains("kafka-pooled-clients"))
      assert(!p.groupNames.contains("kafka-lean-producer"))
      assert(p.settings(KafkaConfGroups.FastOptionsEnabled) == "true")
      assert(p.settings("spark.kafka.consumer.cache.evictorThreadRunInterval") == "0")
    }

    assert(pe.groupNames.contains("kafka-pooled-clients"))
    assert(pe.groupNames.contains("kafka-lean-producer"))
    assert(pe.settings(KafkaConfGroups.PooledClientsEnabled) == "true")
    assert(pe.settings(KafkaConfGroups.LeanProducerEnabled) == "true")
  }

  test("RealKafkaOptions injects fast defaults without overwriting caller options and reaches fixed point") {
    val conf = new SQLConf()
    conf.setConfString(KafkaConfGroups.FastOptionsEnabled, "true")
    conf.setConfString(KafkaConfGroups.LeanProducerEnabled, "true")

    val readBase = Map("kafka.bootstrap.servers" -> "localhost:9092", "subscribe" -> "events", "KAFKA.FETCH.MAX.WAIT.MS" -> "250")
    val tunedRead = RealKafkaOptions.tuneReadOptions(readBase, conf).getOrElse(fail("expected read defaults"))
    assert(tunedRead("KAFKA.FETCH.MAX.WAIT.MS") == "250")
    assert(!tunedRead.contains("kafka.fetch.max.wait.ms"))
    assert(tunedRead("fetchOffset.retryIntervalMs") == "50")
    assert(tunedRead("fetchOffset.numRetries") == "10")
    assert(tunedRead("kafka.retry.backoff.ms") == "10")
    // Fixed point on second pass
    assert(RealKafkaOptions.tuneReadOptions(tunedRead, conf).isEmpty)

    val writeBase = Map("kafka.bootstrap.servers" -> "localhost:9092", "topic" -> "out")
    val tunedWrite = RealKafkaOptions.tuneWriteOptions(writeBase, conf).getOrElse(fail("expected write defaults"))
    assert(tunedWrite("kafka.linger.ms") == "0")
    assert(tunedWrite("kafka.acks") == "1")
    assert(tunedWrite("kafka.enable.idempotence") == "false")
    assert(RealKafkaOptions.tuneWriteOptions(tunedWrite, conf).isEmpty)

    // Transactional or explicitly idempotent producer keeps user safety guarantees
    val txWrite = Map("kafka.bootstrap.servers" -> "localhost:9092", "kafka.transactional.id" -> "tx-1")
    val tunedTx = RealKafkaOptions.tuneWriteOptions(txWrite, conf).getOrElse(fail("expected fast write defaults"))
    assert(tunedTx("kafka.linger.ms") == "0")
    assert(!tunedTx.contains("kafka.acks"))
    assert(!tunedTx.contains("kafka.enable.idempotence"))

    val idemWrite = Map("kafka.bootstrap.servers" -> "localhost:9092", "kafka.enable.idempotence" -> "true")
    val tunedIdem = RealKafkaOptions.tuneWriteOptions(idemWrite, conf).getOrElse(fail("expected fast write defaults"))
    assert(!tunedIdem.contains("kafka.acks"))
  }

  test("InMemoryKafkaRule tunes real-broker streaming reads without affecting sparkykafka:// or inert sessions") {
    val realDf = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:19092")
      .option("subscribe", "devices")
      .option("kafka.fetch.max.wait.ms", "33")
      .load()

    val analyzed = realDf.queryExecution.analyzed
    val rel = analyzed.collectFirst { case r: StreamingRelationV2 => r }.getOrElse(fail(s"no StreamingRelationV2 in $analyzed"))
    assert(rel.extraOptions.get("kafka.fetch.max.wait.ms") == "33")
    assert(rel.extraOptions.get("fetchOffset.retryIntervalMs") == "50")
    assert(rel.extraOptions.get("kafka.retry.backoff.ms") == "10")
    // planRewrites keeps stock KafkaTable (not pooled)
    assert(rel.table.isInstanceOf[KafkaSourceProvider#KafkaTable])

    // Switching on pooledClients wraps the table in InMemoryKafkaTable producing PooledRealKafkaScan
    spark.conf.set(KafkaConfGroups.PooledClientsEnabled, "true")
    try {
      val pooledDf = spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:19092")
        .option("subscribe", "devices")
        .load()
      val pooledRel = pooledDf.queryExecution.analyzed.collectFirst { case r: StreamingRelationV2 => r }.get
      assert(pooledRel.table.isInstanceOf[InMemoryKafkaTable])
      val scan = pooledRel.table.asInstanceOf[InMemoryKafkaTable]
        .newScanBuilder(pooledRel.extraOptions)
        .build()
      assert(scan.isInstanceOf[PooledRealKafkaScan])
      assert(scan.description() == "Kafka (sparky pooled)")
    } finally {
      spark.conf.set(KafkaConfGroups.PooledClientsEnabled, "false")
    }

    // Switching fastOptions OFF makes the rule completely inert for real addresses
    spark.conf.set(KafkaConfGroups.FastOptionsEnabled, "false")
    try {
      val inertDf = spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:19092")
        .option("subscribe", "devices")
        .load()
      val inertRel = inertDf.queryExecution.analyzed.collectFirst { case r: StreamingRelationV2 => r }.get
      assert(inertRel.extraOptions.get("fetchOffset.retryIntervalMs") == null)
      assert(inertRel.extraOptions.get("kafka.fetch.max.wait.ms") == null)
      assert(inertRel.table.isInstanceOf[KafkaSourceProvider#KafkaTable])
    } finally {
      spark.conf.set(KafkaConfGroups.FastOptionsEnabled, "true")
    }

    // In-memory sparkykafka:// still works identically alongside real-Kafka tuning
    val broker = SparkyExtensions.InMemoryKafka.newBroker()
    try {
      broker.send("readings", "k1", "v1")
      val cp = Files.createTempDirectory("real-kafka-tuning-cp-").toString
      val s = spark
      import s.implicits._
      val out = scala.collection.mutable.ArrayBuffer.empty[String]
      val q = spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", broker.bootstrapServers)
        .option("subscribe", "readings")
        .option("startingOffsets", "earliest")
        .load()
        .selectExpr("CAST(value AS STRING)")
        .as[String]
        .writeStream
        .option("checkpointLocation", cp)
        .trigger(org.apache.spark.sql.streaming.Trigger.AvailableNow())
        .foreachBatch { (ds: org.apache.spark.sql.Dataset[String], _: Long) =>
          out ++= ds.collect()
          ()
        }
        .start()
      q.awaitTermination()
      assert(out.toSeq == Seq("v1"))
    } finally {
      broker.close()
    }
  }

  test("InMemoryKafkaRule tunes V1 batch writes (SaveIntoDataSourceCommand) for real brokers") {
    val s = spark
    import s.implicits._
    val plan = SaveIntoDataSourceCommand(
      Seq(("k", "v")).toDF("key", "value").queryExecution.logical,
      new KafkaSourceProvider,
      Map("kafka.bootstrap.servers" -> "localhost:19092", "topic" -> "out"),
      org.apache.spark.sql.SaveMode.Append)

    spark.conf.set(KafkaConfGroups.LeanProducerEnabled, "true")
    try {
      val rewritten = InMemoryKafkaRule(plan).asInstanceOf[SaveIntoDataSourceCommand]
      assert(rewritten.dataSource.isInstanceOf[KafkaSourceProvider])
      assert(rewritten.options("kafka.linger.ms") == "0")
      assert(rewritten.options("kafka.acks") == "1")
      assert(rewritten.options("kafka.enable.idempotence") == "false")
    } finally {
      spark.conf.set(KafkaConfGroups.LeanProducerEnabled, "false")
    }
  }

  test("RealKafkaClientPool starts empty and closes cleanly") {
    RealKafkaClientPool.closeAll()
    assert(RealKafkaClientPool.adminPoolSize == 0)
    assert(RealKafkaClientPool.idleConsumerCount == 0)
  }
}
