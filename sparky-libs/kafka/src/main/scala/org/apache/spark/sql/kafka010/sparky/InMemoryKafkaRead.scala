package org.apache.spark.sql.kafka010.sparky

import java.{util => ju}
import java.time.Duration
import java.util.{Locale, UUID}
import java.util.regex.Pattern

import com.bitsofbigdata.sparky.internal.JavaCompat._

import com.bitsofbigdata.sparky.SparkyExtensions
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.consumer.{Consumer, ConsumerRecord}
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Row, SQLContext}
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.apache.spark.sql.connector.read.{Batch, InputPartition, PartitionReader, PartitionReaderFactory, Scan}
import org.apache.spark.sql.connector.read.streaming.{ContinuousStream, MicroBatchStream}
import org.apache.spark.sql.kafka010._
import org.apache.spark.sql.sources.{BaseRelation, TableScan}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/** Which Kafka addresses are in-memory brokers, and Spark's options helpers that are private in its provider. */
private[kafka010] object InMemoryKafkaOptions {

  /**
   * Addresses of in-memory brokers have the scheme `sparkykafka://` (`sparkykafka://kafka-1a2b3c4d:9092`);
   * any other address, e.g. `kafka:9092` of a Docker broker, stays with Spark's connector.
   */
  def isInMemory(bootstrapServers: String): Boolean =
    bootstrapServers.split(',').map(_.trim.toLowerCase(Locale.ROOT)).exists(_.startsWith("sparkykafka://"))

  def inMemory(options: collection.Map[String, String]): Boolean =
    CaseInsensitiveMap(options.toMap).get("kafka.bootstrap.servers").exists(isInMemory)

  def inMemory(options: CaseInsensitiveStringMap): Boolean =
    Option(options.get("kafka.bootstrap.servers")).exists(isInMemory)

  /** The `kafka.`-prefixed options without the prefix (KafkaSourceProvider.convertToSpecifiedParams). */
  def specifiedKafkaParams(params: collection.Map[String, String]): Map[String, String] =
    params.collect { case (k, v) if k.toLowerCase(Locale.ROOT).startsWith("kafka.") => k.drop(6) -> v }.toMap

  def failOnDataLoss(params: CaseInsensitiveMap[String]): Boolean = params.getOrElse("failondataloss", "true").toBoolean

  def streamingGroupId(params: CaseInsensitiveMap[String], checkpointLocation: String): String =
    s"${params.getOrElse("groupidprefix", "spark-kafka-source")}-${UUID.randomUUID}-${checkpointLocation.hashCode}"

  private def broker(kafkaParams: ju.Map[String, Object]) =
    SparkyExtensions.InMemoryKafka.broker(String.valueOf(kafkaParams.get("bootstrap.servers")))

  private def consumer(kafkaParams: ju.Map[String, Object]): Consumer[Array[Byte], Array[Byte]] =
    SparkyExtensions.InMemoryKafka.createConsumer[Array[Byte], Array[Byte]](kafkaParams)

  /**
   * Spark's own strategies (`assign`, `subscribe`, `subscribePattern`), with their clients from the
   * in-memory broker named by `bootstrap.servers`. Everything else (offset lookups, partitions of
   * a subscription) stays Spark's code.
   */
  def strategy(params: CaseInsensitiveMap[String]): ConsumerStrategy = {
    val lower = params.map { case (k, v) => k.toLowerCase(Locale.ROOT) -> v }
    lower.collectFirst { case (k, v) if Set("assign", "subscribe", "subscribepattern").contains(k) => k -> v } match {
      case Some(("assign", v)) =>
        new AssignStrategy(JsonUtils.partitions(v)) {
          override def createAdmin(kafkaParams: ju.Map[String, Object]): Admin = broker(kafkaParams).createAdmin()
          override def createConsumer(kafkaParams: ju.Map[String, Object]): Consumer[Array[Byte], Array[Byte]] = {
            val c = consumer(kafkaParams)
            c.assign(ju.Arrays.asList(partitions: _*))
            c
          }
        }
      case Some(("subscribe", v)) =>
        new SubscribeStrategy(v.split(",").map(_.trim).filter(_.nonEmpty).toSeq) {
          override def createAdmin(kafkaParams: ju.Map[String, Object]): Admin = broker(kafkaParams).createAdmin()
          override def createConsumer(kafkaParams: ju.Map[String, Object]): Consumer[Array[Byte], Array[Byte]] = {
            val c = consumer(kafkaParams)
            c.subscribe(topics.asJava)
            c
          }
        }
      case Some((_, v)) =>
        new SubscribePatternStrategy(v.trim) {
          override def createAdmin(kafkaParams: ju.Map[String, Object]): Admin = broker(kafkaParams).createAdmin()
          override def createConsumer(kafkaParams: ju.Map[String, Object]): Consumer[Array[Byte], Array[Byte]] = {
            val c = consumer(kafkaParams)
            c.subscribe(Pattern.compile(topicPattern))
            c
          }
        }
      case None => throw new IllegalArgumentException(
        "One of the following options must be specified for Kafka source: subscribe, subscribePattern, assign.")
    }
  }
}

/**
 * The records of one planned offset range, read with an in-memory consumer: what Spark's
 * `KafkaDataConsumer` does against a real broker, without polling waits (every record of the range
 * is there when the range is planned).
 */
private[kafka010] final class InMemoryRangeReader(
    range: KafkaOffsetRange,
    executorKafkaParams: ju.Map[String, Object],
    failOnDataLoss: Boolean)
  extends Iterator[ConsumerRecord[Array[Byte], Array[Byte]]] with AutoCloseable with Logging {

  private val tp = range.topicPartition
  private val consumer = SparkyExtensions.InMemoryKafka.createConsumer[Array[Byte], Array[Byte]](executorKafkaParams)
  private val (earliest, latest, until, from) =
    try {
      consumer.assign(ju.Collections.singletonList(tp))
      val e = consumer.beginningOffsets(ju.Collections.singletonList(tp)).get(tp).longValue
      val l = consumer.endOffsets(ju.Collections.singletonList(tp)).get(tp).longValue
      val u = range.untilOffset match {
        case KafkaOffsetRangeLimit.EARLIEST => e
        case KafkaOffsetRangeLimit.LATEST   => l
        case o if o < 0                     => l
        case o                              => o
      }
      val wanted = range.fromOffset match {
        case KafkaOffsetRangeLimit.LATEST   => l
        case KafkaOffsetRangeLimit.EARLIEST => e
        case o if o < 0                     => e
        case o                              => o
      }
      val f =
        if (wanted < e) {
          lost(s"Cannot fetch offset $wanted of $tp: the earliest available offset is $e.")
          e
        } else wanted
      consumer.seek(tp, f)
      (e, l, u, f)
    } catch {
      case t: Throwable =>
        consumer.close()
        throw t
    }

  private var buffer: Iterator[ConsumerRecord[Array[Byte], Array[Byte]]] = Iterator.empty

  private def lost(message: String): Unit =
    if (failOnDataLoss) throw new IllegalStateException(message + " " + KafkaSourceProvider.INSTRUCTION_FOR_FAIL_ON_DATA_LOSS_FALSE)
    else logWarning(message)

  override def hasNext: Boolean = {
    while (!buffer.hasNext && consumer.position(tp) < until) {
      val before = consumer.position(tp)
      val polled = consumer.poll(Duration.ZERO).records(tp).asScala.filter(_.offset < until)
      buffer = polled.iterator
      if (polled.isEmpty && consumer.position(tp) == before) {
        lost(s"Cannot fetch records of $tp in [$before, $until): they are no longer in the broker.")
        return false
      }
    }
    buffer.hasNext
  }

  override def next(): ConsumerRecord[Array[Byte], Array[Byte]] = {
    if (!hasNext) throw new NoSuchElementException(s"$tp: end of range $from-$until")
    buffer.next()
  }

  override def close(): Unit = consumer.close()
}

/** Reads a planned `KafkaBatchInputPartition` (micro-batch or V2 batch) from the in-memory broker. */
private[kafka010] object InMemoryReaderFactory extends PartitionReaderFactory {
  override def createReader(partition: InputPartition): PartitionReader[org.apache.spark.sql.catalyst.InternalRow] = {
    val p = partition.asInstanceOf[KafkaBatchInputPartition]
    new PartitionReader[org.apache.spark.sql.catalyst.InternalRow] {
      private val records = new InMemoryRangeReader(p.offsetRange, p.executorKafkaParams, p.failOnDataLoss)
      private val toRow = new KafkaRecordToRowConverter().toUnsafeRowProjector(p.includeHeaders)
      private var row: UnsafeRow = _

      override def next(): Boolean = records.hasNext && { row = toRow(records.next()); true }
      override def get(): UnsafeRow = row
      override def close(): Unit = records.close()
    }
  }
}

/**
 * `KafkaScan` (private in Spark's provider) on the in-memory broker: Spark's `KafkaMicroBatchStream`
 * and `KafkaBatch` plan the offsets (limits, `AvailableNow`, checkpoint format, data-loss checks)
 * with an `Admin` from the in-memory broker; only the reader factory is replaced.
 */
private[kafka010] final class InMemoryKafkaScan(options: CaseInsensitiveStringMap) extends Scan {
  import KafkaSourceProvider._

  private val params = CaseInsensitiveMap(options.asScala.toMap)
  private val includeHeaders = options.getBoolean(INCLUDE_HEADERS, false)

  override def readSchema(): StructType = KafkaRecordToRowConverter.kafkaSchema(includeHeaders)

  override def description(): String = "Kafka (sparky in-memory)"

  override def toMicroBatchStream(checkpointLocation: String): MicroBatchStream = {
    val groupId = InMemoryKafkaOptions.streamingGroupId(params, checkpointLocation)
    val specified = InMemoryKafkaOptions.specifiedKafkaParams(params)
    val startingOffsets = getKafkaOffsetRangeLimit(params, STARTING_TIMESTAMP_OPTION_KEY,
      STARTING_OFFSETS_BY_TIMESTAMP_OPTION_KEY, STARTING_OFFSETS_OPTION_KEY, LatestOffsetRangeLimit)
    val offsetReader = KafkaOffsetReader.build(InMemoryKafkaOptions.strategy(params),
      kafkaParamsForDriver(specified), params, driverGroupIdPrefix = s"$groupId-driver")
    new KafkaMicroBatchStream(offsetReader, kafkaParamsForExecutors(specified, groupId), options,
      checkpointLocation, startingOffsets, InMemoryKafkaOptions.failOnDataLoss(params)) {
      override def createReaderFactory(): PartitionReaderFactory = InMemoryReaderFactory
    }
  }

  override def toBatch: Batch = {
    val (starting, ending) = InMemoryKafkaScan.batchRange(params)
    new KafkaBatch(InMemoryKafkaOptions.strategy(params), params, InMemoryKafkaOptions.specifiedKafkaParams(params),
      InMemoryKafkaOptions.failOnDataLoss(params), starting, ending, includeHeaders) {
      override def createReaderFactory(): PartitionReaderFactory = InMemoryReaderFactory
    }
  }

  override def toContinuousStream(checkpointLocation: String): ContinuousStream =
    throw new UnsupportedOperationException("sparky-kafka: continuous processing is not supported by the in-memory broker")
}

private[kafka010] object InMemoryKafkaScan {
  import KafkaSourceProvider._

  def batchRange(params: CaseInsensitiveMap[String]): (KafkaOffsetRangeLimit, KafkaOffsetRangeLimit) = {
    val starting = getKafkaOffsetRangeLimit(params, STARTING_TIMESTAMP_OPTION_KEY,
      STARTING_OFFSETS_BY_TIMESTAMP_OPTION_KEY, STARTING_OFFSETS_OPTION_KEY, EarliestOffsetRangeLimit)
    val ending = getKafkaOffsetRangeLimit(params, ENDING_TIMESTAMP_OPTION_KEY,
      ENDING_OFFSETS_BY_TIMESTAMP_OPTION_KEY, ENDING_OFFSETS_OPTION_KEY, LatestOffsetRangeLimit)
    KafkaSparkCompat.checkOffsetLimitValidity(starting, ending)
    (starting, ending)
  }
}

/**
 * `spark.read.format("kafka")` (Spark's V1 path, `KafkaRelation`) on the in-memory broker: offsets
 * planned by Spark's `KafkaOffsetReader`, records read per range.
 */
private[kafka010] final class InMemoryKafkaRelation(
    override val sqlContext: SQLContext,
    sourceOptions: CaseInsensitiveMap[String],
    failOnDataLoss: Boolean,
    includeHeaders: Boolean,
    startingOffsets: KafkaOffsetRangeLimit,
    endingOffsets: KafkaOffsetRangeLimit)
  extends BaseRelation with TableScan {

  override def schema: StructType = KafkaRecordToRowConverter.kafkaSchema(includeHeaders)

  override def buildScan(): RDD[Row] = {
    val specified = InMemoryKafkaOptions.specifiedKafkaParams(sourceOptions)
    val groupId = KafkaSourceProvider.batchUniqueGroupId(sourceOptions)
    val offsetReader = KafkaOffsetReader.build(InMemoryKafkaOptions.strategy(sourceOptions),
      KafkaSourceProvider.kafkaParamsForDriver(specified), sourceOptions, driverGroupIdPrefix = s"$groupId-driver")
    val ranges = try offsetReader.getOffsetRangesFromUnresolvedOffsets(startingOffsets, endingOffsets)
    finally offsetReader.close()

    val executorParams = KafkaSourceProvider.kafkaParamsForExecutors(specified, groupId)
    val (headers, failOnLoss) = (includeHeaders, failOnDataLoss)
    val rdd = sqlContext.sparkContext.parallelize(ranges, math.max(1, ranges.size)).mapPartitions { it =>
      val converter = new KafkaRecordToRowConverter()
      val toRow = if (headers) converter.toInternalRowWithHeaders else converter.toInternalRowWithoutHeaders
      it.flatMap { range =>
        val records = new InMemoryRangeReader(range, executorParams, failOnLoss)
        try records.map(toRow).toVector finally records.close()
      }
    }
    org.apache.spark.sql.sparky.SparkSessionCompat.internalCreateDataFrame(
      sqlContext, rdd.setName("kafka (sparky in-memory)"), schema).rdd
  }

  override def toString: String = s"InMemoryKafkaRelation(start=$startingOffsets, end=$endingOffsets)"
}

private[kafka010] object InMemoryKafkaRelation {

  /**
   * The in-memory counterpart of Spark's `KafkaRelation`, or None when it reads a real broker.
   * `KafkaRelation` keeps its options in private fields: read by reflection (Spark 4.2 layout; a
   * change fails here with NoSuchFieldException, not silently).
   */
  def of(relation: KafkaRelation): Option[InMemoryKafkaRelation] = {
    def field[T](name: String): T = {
      val f = classOf[KafkaRelation].getDeclaredField(name)
      f.setAccessible(true)
      f.get(relation).asInstanceOf[T]
    }
    val options = field[CaseInsensitiveMap[String]]("sourceOptions")
    if (!InMemoryKafkaOptions.inMemory(options)) None
    else Some(new InMemoryKafkaRelation(relation.sqlContext, options, field[Boolean]("failOnDataLoss"),
      field[Boolean]("includeHeaders"), field[KafkaOffsetRangeLimit]("startingOffsets"), field[KafkaOffsetRangeLimit]("endingOffsets")))
  }
}
