package org.apache.spark.sql.kafka010.sparky

import java.{util => ju}
import java.lang.reflect.{InvocationHandler, InvocationTargetException, Method, Proxy}
import java.time.Duration
import java.util.Locale
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedDeque, TimeoutException}

import com.bitsofbigdata.sparky.internal.JavaCompat._
import scala.util.control.NonFatal

import com.bitsofbigdata.sparky.kafka.KafkaConfGroups
import org.apache.kafka.clients.admin.{Admin, AdminClientConfig}
import org.apache.kafka.clients.consumer.{ConsumerConfig, ConsumerRecord, KafkaConsumer, OffsetOutOfRangeException}
import org.apache.spark.internal.Logging
import org.apache.spark.internal.config.Network.NETWORK_TIMEOUT
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Row, SQLContext}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.apache.spark.sql.connector.catalog.{SupportsRead, Table}
import org.apache.spark.sql.connector.read.{Batch, InputPartition, PartitionReader, PartitionReaderFactory, Scan}
import org.apache.spark.sql.connector.read.streaming.{ContinuousStream, MicroBatchStream}
import org.apache.spark.sql.connector.write.LogicalWriteInfo
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.kafka010._
import org.apache.spark.sql.sources.{BaseRelation, TableScan}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * Fast defaults for Spark's `format("kafka")` against a **real** Kafka broker.
 * Never overwrites any option explicitly specified by the caller (case-insensitive).
 */
private[kafka010] object RealKafkaOptions {
  import java.util.UUID
  /** The `kafka.`-prefixed options without the prefix (KafkaSourceProvider.convertToSpecifiedParams). */
  def specifiedKafkaParams(params: collection.Map[String, String]): Map[String, String] =
    params.collect { case (k, v) if k.toLowerCase(Locale.ROOT).startsWith("kafka.") => k.drop(6) -> v }.toMap

  def failOnDataLoss(params: CaseInsensitiveMap[String]): Boolean = params.getOrElse("failondataloss", "true").toBoolean

  def streamingGroupId(params: CaseInsensitiveMap[String], checkpointLocation: String): String =
    s"${params.getOrElse("groupidprefix", "spark-kafka-source")}-${UUID.randomUUID}-${checkpointLocation.hashCode}"

  import KafkaSourceProvider._

  def batchRange(params: CaseInsensitiveMap[String]): (KafkaOffsetRangeLimit, KafkaOffsetRangeLimit) = {
    val starting = getKafkaOffsetRangeLimit(params, STARTING_TIMESTAMP_OPTION_KEY,
      STARTING_OFFSETS_BY_TIMESTAMP_OPTION_KEY, STARTING_OFFSETS_OPTION_KEY, EarliestOffsetRangeLimit)
    val ending = getKafkaOffsetRangeLimit(params, ENDING_TIMESTAMP_OPTION_KEY,
      ENDING_OFFSETS_BY_TIMESTAMP_OPTION_KEY, ENDING_OFFSETS_OPTION_KEY, LatestOffsetRangeLimit)
    KafkaSparkCompat.checkOffsetLimitValidity(starting, ending)
    (starting, ending)
  }


  /** Read defaults that change no results: no 500 ms fetch wait, short client backoffs. See also [[OffsetRetryDefaults]]. */
  val FastReadDefaults: Seq[(String, String)] = Seq(
    "kafka.fetch.max.wait.ms"        -> "10",
    "kafka.retry.backoff.ms"         -> "10",
    "kafka.retry.backoff.max.ms"     -> "100",
    "kafka.reconnect.backoff.ms"     -> "10",
    "kafka.reconnect.backoff.max.ms" -> "100"
  )

  /**
   * How a query waits for a topic or partition leader that is not visible yet: as long as Spark's own
   * 3 attempts, 1000 ms apart, but asking every 50 ms. The two options only make sense together, so
   * they are set only if the caller set neither.
   */
  val OffsetRetryDefaults: Seq[(String, String)] = Seq(
    "fetchOffset.retryIntervalMs" -> "50",
    "fetchOffset.numRetries"      -> "60"
  )

  /** Semantics-preserving write defaults. */
  val FastWriteDefaults: Seq[(String, String)] = Seq(
    "kafka.linger.ms"                -> "0",
    "kafka.retry.backoff.ms"         -> "10",
    "kafka.retry.backoff.max.ms"     -> "100",
    "kafka.reconnect.backoff.ms"     -> "10",
    "kafka.reconnect.backoff.max.ms" -> "100"
  )

  /** `patchedEngine` single-broker write defaults (skips `InitProducerId` RPC when idempotence is not requested). */
  val LeanWriteDefaults: Seq[(String, String)] = Seq(
    "kafka.enable.idempotence"     -> "false",
    "kafka.acks"                   -> "1"
  )

  def fastOptionsEnabled(conf: SQLConf): Boolean =
    conf.getConfString(KafkaConfGroups.FastOptionsEnabled, "false").equalsIgnoreCase("true")

  def pooledClientsEnabled(conf: SQLConf): Boolean =
    conf.getConfString(KafkaConfGroups.PooledClientsEnabled, "false").equalsIgnoreCase("true")

  def leanProducerEnabled(conf: SQLConf): Boolean =
    conf.getConfString(KafkaConfGroups.LeanProducerEnabled, "false").equalsIgnoreCase("true")

  /** Returns `Some(updated)` if at least one default was added, else `None` (idempotent fixed point). */
  def addMissing(options: Map[String, String], defaults: Seq[(String, String)]): Option[Map[String, String]] = {
    val existingLower = options.keySet.map(_.toLowerCase(Locale.ROOT))
    val additions = defaults.filterNot { case (k, _) => existingLower.contains(k.toLowerCase(Locale.ROOT)) }
    if (additions.isEmpty) None else Some(options ++ additions)
  }

  /** Returns `Some(updated)` if at least one default was added to a `CaseInsensitiveStringMap`. */
  def addMissing(options: CaseInsensitiveStringMap, defaults: Seq[(String, String)]): Option[CaseInsensitiveStringMap] = {
    val map = options.asScala.toMap
    addMissing(map, defaults).map(m => new CaseInsensitiveStringMap(m.asJava))
  }

  /** The read defaults for a reader with these option names (any case). */
  private def readDefaults(names: collection.Set[String]): Seq[(String, String)] = {
    val lower = names.map(_.toLowerCase(Locale.ROOT))
    val setsRetries = OffsetRetryDefaults.exists { case (k, _) => lower.contains(k.toLowerCase(Locale.ROOT)) }
    if (setsRetries) FastReadDefaults else FastReadDefaults ++ OffsetRetryDefaults
  }

  def writeDefaults(existing: Map[String, String], fast: Boolean, lean: Boolean): Seq[(String, String)] = {
    val lower = existing.map { case (k, v) => k.toLowerCase(Locale.ROOT) -> v }
    val fastPart = if (fast) FastWriteDefaults else Nil
    // Do not inject acks=1 / enable.idempotence=false if caller requested transactional or idempotent producer.
    val userWantsIdempotence =
      lower.contains("kafka.transactional.id") ||
        lower.get("kafka.enable.idempotence").exists(_.equalsIgnoreCase("true"))
    val leanPart = if (lean && !userWantsIdempotence) LeanWriteDefaults else Nil
    fastPart ++ leanPart
  }

  def tuneReadOptions(options: Map[String, String], conf: SQLConf): Option[Map[String, String]] =
    if (!fastOptionsEnabled(conf)) None else addMissing(options, readDefaults(options.keySet))

  def tuneReadOptions(options: CaseInsensitiveStringMap, conf: SQLConf): Option[CaseInsensitiveStringMap] =
    if (!fastOptionsEnabled(conf)) None else addMissing(options, readDefaults(options.keySet.asScala))

  def tuneWriteOptions(options: Map[String, String], conf: SQLConf): Option[Map[String, String]] = {
    val defaults = writeDefaults(options, fastOptionsEnabled(conf), leanProducerEnabled(conf))
    if (defaults.isEmpty) None else addMissing(options, defaults)
  }

  def tuneWriteInfo(info: LogicalWriteInfo, conf: SQLConf): LogicalWriteInfo = {
    val map = info.options.asScala.toMap
    tuneWriteOptions(map, conf) match {
      case None => info
      case Some(updated) =>
        val updatedMap = new CaseInsensitiveStringMap(updated.asJava)
        new LogicalWriteInfo {
          override def options(): CaseInsensitiveStringMap = updatedMap
          override def queryId(): String                   = info.queryId()
          override def schema(): StructType                = info.schema()
        }
    }
  }
}

/**
 * JVM-wide pools of real Kafka `Admin` and `KafkaConsumer` instances for `patchedEngine` tests.
 *
 * Spark's stock `KafkaOffsetReaderAdmin` opens and closes a brand-new `AdminClient` on every
 * streaming/batch query, and `InternalKafkaConsumerPool` keys consumers by `(UUID-groupId, tp)` so
 * every new query or topic misses the cache. Pooling by `(bootstrap.servers, auth/client params)`
 * reuses existing TCP connections across queries and tests.
 */
private[kafka010] object RealKafkaClientPool extends Logging {

  private type PoolKey = Seq[(String, String)]

  private val ValidAdminKeys: Set[String] = AdminClientConfig.configNames().asScala.toSet
  private val ConsumerPoolKeyIgnored: Set[String] = Set(
    ConsumerConfig.GROUP_ID_CONFIG,
    ConsumerConfig.CLIENT_ID_CONFIG
  )

  private val admins = new ConcurrentHashMap[PoolKey, Admin]()
  private val consumers = new ConcurrentHashMap[PoolKey, ConcurrentLinkedDeque[KafkaConsumer[Array[Byte], Array[Byte]]]]()

  @volatile private var shutdownRegistered = false

  private def ensureShutdownHook(): Unit = if (!shutdownRegistered) synchronized {
    if (!shutdownRegistered) {
      shutdownRegistered = true
      Runtime.getRuntime.addShutdownHook(new Thread(() => closeAll(), "sparky-real-kafka-pool-shutdown"))
    }
  }

  private def adminParams(driverParams: ju.Map[String, Object]): ju.Map[String, Object] = {
    val filtered = new ju.HashMap[String, Object]()
    driverParams.asScala.foreach { case (k, v) =>
      if (ValidAdminKeys.contains(k) && v != null) filtered.put(k, v)
    }
    filtered
  }

  private def poolKey(params: ju.Map[String, Object], ignore: Set[String] = Set.empty): PoolKey =
    params.asScala.toSeq
      .collect { case (k, v) if !ignore.contains(k) && v != null => k -> String.valueOf(v) }
      .sortBy(_._1)

  /** Returns a non-closing proxy over a shared thread-safe `Admin` for the given driver params. */
  def acquireAdmin(driverParams: ju.Map[String, Object]): Admin = {
    ensureShutdownHook()
    val filtered = adminParams(driverParams)
    val key = poolKey(filtered)
    val real = admins.computeIfAbsent(key, _ => Admin.create(filtered))
    nonClosingAdmin(real)
  }

  private def nonClosingAdmin(delegate: Admin): Admin =
    Proxy.newProxyInstance(
      classOf[Admin].getClassLoader,
      Array[Class[_]](classOf[Admin]),
      new InvocationHandler {
        override def invoke(proxy: Any, method: Method, args: Array[AnyRef]): AnyRef = {
          if (method.getName == "close") null
          else try method.invoke(delegate, (if (args == null) Array.emptyObjectArray else args): _*)
          catch { case e: InvocationTargetException => throw e.getCause }
        }
      }
    ).asInstanceOf[Admin]

  private def consumerConfig(executorParams: ju.Map[String, Object]): (PoolKey, ju.Map[String, Object]) = {
    val copy = new ju.HashMap[String, Object](executorParams)
    copy.put(ConsumerConfig.GROUP_ID_CONFIG, "sparky-pooled-consumer")
    copy.remove(ConsumerConfig.CLIENT_ID_CONFIG)
    copy.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
    (poolKey(copy, ConsumerPoolKeyIgnored), copy)
  }

  /** Borrows an idle real `KafkaConsumer` for `executorParams`, or creates one if none is idle. */
  def borrowConsumer(executorParams: ju.Map[String, Object]): (PoolKey, KafkaConsumer[Array[Byte], Array[Byte]]) = {
    ensureShutdownHook()
    val (key, cfg) = consumerConfig(executorParams)
    val deque = consumers.computeIfAbsent(key, _ => new ConcurrentLinkedDeque())
    val existing = deque.pollFirst()
    val consumer = if (existing != null) existing else new KafkaConsumer[Array[Byte], Array[Byte]](cfg)
    (key, consumer)
  }

  /** Returns a healthy consumer to the pool after clearing its partition assignment. */
  def returnConsumer(key: PoolKey, consumer: KafkaConsumer[Array[Byte], Array[Byte]]): Unit = {
    try {
      consumer.assign(ju.Collections.emptyList())
      val deque = consumers.computeIfAbsent(key, _ => new ConcurrentLinkedDeque())
      deque.offerFirst(consumer)
    } catch {
      case NonFatal(_) => invalidateConsumer(consumer)
    }
  }

  /** Closes and discards an unhealthy consumer. */
  def invalidateConsumer(consumer: KafkaConsumer[Array[Byte], Array[Byte]]): Unit =
    try consumer.close(Duration.ofSeconds(1))
    catch { case NonFatal(_) => () }

  /** Closes every pooled client (also called from JVM shutdown hook; exposed for tests). */
  def closeAll(): Unit = {
    val adminIt = admins.entrySet().iterator()
    while (adminIt.hasNext) {
      val e = adminIt.next()
      adminIt.remove()
      try e.getValue.close(Duration.ofSeconds(2))
      catch { case NonFatal(_) => () }
    }
    val consumerIt = consumers.entrySet().iterator()
    while (consumerIt.hasNext) {
      val e = consumerIt.next()
      consumerIt.remove()
      val deque = e.getValue
      var c = deque.pollFirst()
      while (c != null) {
        invalidateConsumer(c)
        c = deque.pollFirst()
      }
    }
  }

  /** Exposed for unit tests. */
  private[sparky] def adminPoolSize: Int = admins.size()

  /** Exposed for unit tests. */
  private[sparky] def idleConsumerCount: Int =
    consumers.values().asScala.map(_.size()).sum
}

/**
 * Reads one planned `KafkaOffsetRange` from a **real** Kafka broker using a pooled `KafkaConsumer`.
 *
 * Fast paths over stock `KafkaDataConsumer`:
 *  - empty resolved range (`fromOffset >= untilOffset >= 0`) does zero network I/O;
 *  - resolved ranges (`fromOffset >= 0 && untilOffset >= 0`) skip the per-poll
 *    `beginningOffsets`/`endOffsets` RPCs unless a poll stalls or hits `OffsetOutOfRangeException`;
 *  - the `KafkaConsumer` connection is reused across queries and topics.
 */
private[kafka010] final class PooledRealKafkaRangeReader(
    range: KafkaOffsetRange,
    executorKafkaParams: ju.Map[String, Object],
    pollTimeoutMs: Long,
    failOnDataLoss: Boolean)
  extends Iterator[ConsumerRecord[Array[Byte], Array[Byte]]] with AutoCloseable with Logging {

  private val tp = range.topicPartition
  private val shortCircuitEmpty = range.fromOffset >= 0 && range.untilOffset >= 0 && range.fromOffset >= range.untilOffset

  private var poolKey: Seq[(String, String)] = _
  private var consumer: KafkaConsumer[Array[Byte], Array[Byte]] = _
  private var healthy: Boolean = true
  private var closed: Boolean = false

  private var nextOffset: Long = 0L
  private var until: Long = 0L
  private var buffer: Iterator[ConsumerRecord[Array[Byte], Array[Byte]]] = Iterator.empty

  if (!shortCircuitEmpty) {
    val borrowed = RealKafkaClientPool.borrowConsumer(executorKafkaParams)
    poolKey = borrowed._1
    consumer = borrowed._2
    try {
      consumer.assign(ju.Collections.singletonList(tp))
      val needsEarliest = range.fromOffset < 0 || range.untilOffset == KafkaOffsetRangeLimit.EARLIEST
      lazy val earliest = consumer.beginningOffsets(ju.Collections.singletonList(tp)).get(tp).longValue
      lazy val latest   = consumer.endOffsets(ju.Collections.singletonList(tp)).get(tp).longValue

      val resolvedFrom = range.fromOffset match {
        case KafkaOffsetRangeLimit.EARLIEST => earliest
        case KafkaOffsetRangeLimit.LATEST   => latest
        case o if o < 0                     => earliest
        case o                              => o
      }
      val resolvedUntil = range.untilOffset match {
        case KafkaOffsetRangeLimit.EARLIEST => earliest
        case KafkaOffsetRangeLimit.LATEST   => latest
        case o if o < 0                     => latest
        case o                              => o
      }
      val adjustedFrom =
        if (needsEarliest && resolvedFrom < earliest) {
          lost(s"Cannot fetch offset $resolvedFrom of $tp: earliest available offset is $earliest.")
          earliest
        } else resolvedFrom

      nextOffset = adjustedFrom
      until = resolvedUntil
      if (nextOffset < until) {
        consumer.seek(tp, nextOffset)
      } else {
        close()
      }
    } catch {
      case t: Throwable =>
        healthy = false
        close()
        throw t
    }
  } else {
    closed = true
  }

  private def lost(message: String): Unit =
    if (failOnDataLoss) throw new IllegalStateException(message + " " + KafkaSourceProvider.INSTRUCTION_FOR_FAIL_ON_DATA_LOSS_FALSE)
    else logWarning(message)

  override def hasNext: Boolean = {
    if (closed) return buffer.hasNext
    while (!buffer.hasNext && nextOffset < until) {
      val deadlineNs = System.nanoTime() + Math.max(1L, pollTimeoutMs) * 1000000L
      var fetched = false
      while (!fetched && nextOffset < until) {
        val remainingMs = (deadlineNs - System.nanoTime()) / 1000000L
        val stepMs = Math.max(1L, Math.min(remainingMs, 100L))
        try {
          val polled = consumer.poll(Duration.ofMillis(stepMs)).records(tp)
          val posAfter = consumer.position(tp)
          if (!polled.isEmpty) {
            val filtered = polled.asScala.filter(r => r.offset >= nextOffset && r.offset < until)
            nextOffset = Math.max(nextOffset, Math.min(posAfter, until))
            if (filtered.nonEmpty) {
              buffer = filtered.iterator
              fetched = true
            }
          } else if (posAfter > nextOffset) {
            // Control/aborted records advanced position past nextOffset
            nextOffset = Math.min(posAfter, until)
          } else {
            val earliest = consumer.beginningOffsets(ju.Collections.singletonList(tp)).get(tp).longValue
            val latest   = consumer.endOffsets(ju.Collections.singletonList(tp)).get(tp).longValue
            if (nextOffset < earliest) {
              lost(s"Cannot fetch offset $nextOffset of $tp: earliest available offset is $earliest.")
              nextOffset = Math.min(earliest, until)
              if (nextOffset < until) consumer.seek(tp, nextOffset)
            } else if (nextOffset >= latest) {
              lost(s"Cannot fetch offset $nextOffset of $tp: latest available offset is $latest.")
              nextOffset = until
            } else if (System.nanoTime() >= deadlineNs) {
              healthy = false
              throw new TimeoutException(
                s"Cannot fetch record for $tp offset $nextOffset in $pollTimeoutMs milliseconds")
            }
          }
        } catch {
          case e: OffsetOutOfRangeException =>
            val earliest = consumer.beginningOffsets(ju.Collections.singletonList(tp)).get(tp).longValue
            lost(s"Offset $nextOffset of $tp is out of range (earliest: $earliest): ${e.getMessage}")
            nextOffset = Math.min(earliest, until)
            if (nextOffset < until) consumer.seek(tp, nextOffset)
          case t: Throwable =>
            healthy = false
            throw t
        }
      }
    }
    buffer.hasNext
  }

  override def next(): ConsumerRecord[Array[Byte], Array[Byte]] = {
    if (!hasNext) throw new NoSuchElementException(s"$tp: end of range ${range.fromOffset}-$until")
    buffer.next()
  }

  override def close(): Unit = if (!closed) {
    closed = true
    if (consumer != null) {
      val c = consumer
      consumer = null
      if (healthy && !Thread.currentThread().isInterrupted) {
        RealKafkaClientPool.returnConsumer(poolKey, c)
      } else {
        RealKafkaClientPool.invalidateConsumer(c)
      }
    }
  }
}

private[kafka010] object PooledRealReaderFactory extends PartitionReaderFactory {
  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    val p = partition.asInstanceOf[KafkaBatchInputPartition]
    new PartitionReader[InternalRow] {
      private val records = new PooledRealKafkaRangeReader(p.offsetRange, p.executorKafkaParams, p.pollTimeoutMs, p.failOnDataLoss)
      private val toRow   = new KafkaRecordToRowConverter().toUnsafeRowProjector(p.includeHeaders)
      private var row: UnsafeRow = _

      override def next(): Boolean = records.hasNext && { row = toRow(records.next()); true }
      override def get(): UnsafeRow = row
      override def close(): Unit = records.close()
    }
  }
}

private[kafka010] object PooledRealKafkaStrategies {

  /** Spark's `ConsumerStrategy` subclasses using the pooled real `AdminClient`. */
  def strategy(params: CaseInsensitiveMap[String]): ConsumerStrategy = {
    val lower = params.map { case (k, v) => k.toLowerCase(Locale.ROOT) -> v }
    lower.collectFirst { case (k, v) if Set("assign", "subscribe", "subscribepattern").contains(k) => k -> v } match {
      case Some(("assign", v)) =>
        new AssignStrategy(JsonUtils.partitions(v)) {
          override def createAdmin(kafkaParams: ju.Map[String, Object]): Admin =
            RealKafkaClientPool.acquireAdmin(kafkaParams)
        }
      case Some(("subscribe", v)) =>
        new SubscribeStrategy(v.split(",").map(_.trim).filter(_.nonEmpty).toSeq) {
          override def createAdmin(kafkaParams: ju.Map[String, Object]): Admin =
            RealKafkaClientPool.acquireAdmin(kafkaParams)
        }
      case Some((_, v)) =>
        new SubscribePatternStrategy(v.trim) {
          override def createAdmin(kafkaParams: ju.Map[String, Object]): Admin =
            RealKafkaClientPool.acquireAdmin(kafkaParams)
        }
      case None => throw new IllegalArgumentException(
        "One of the following options must be specified for Kafka source: subscribe, subscribePattern, assign.")
    }
  }
}

/**
 * Spark's `KafkaScan` backed by pooled real `AdminClient` + `KafkaConsumer` (used on `patchedEngine`
 * when `spark.sparky.kafka.pooledClients.enabled=true`).
 */
private[kafka010] final class PooledRealKafkaScan(options: CaseInsensitiveStringMap, delegate: Table) extends Scan {
  import KafkaSourceProvider._

  private val params         = CaseInsensitiveMap(options.asScala.toMap)
  private val includeHeaders = options.getBoolean(INCLUDE_HEADERS, false)

  override def readSchema(): StructType = KafkaRecordToRowConverter.kafkaSchema(includeHeaders)

  override def description(): String = "Kafka (sparky pooled)"

  override def toMicroBatchStream(checkpointLocation: String): MicroBatchStream = {
    val groupId = RealKafkaOptions.streamingGroupId(params, checkpointLocation)
    val specified = RealKafkaOptions.specifiedKafkaParams(params)
    val startingOffsets = getKafkaOffsetRangeLimit(params, STARTING_TIMESTAMP_OPTION_KEY,
      STARTING_OFFSETS_BY_TIMESTAMP_OPTION_KEY, STARTING_OFFSETS_OPTION_KEY, LatestOffsetRangeLimit)
    val offsetReader = KafkaOffsetReader.build(PooledRealKafkaStrategies.strategy(params),
      kafkaParamsForDriver(specified), params, driverGroupIdPrefix = s"$groupId-driver")
    new KafkaMicroBatchStream(offsetReader, kafkaParamsForExecutors(specified, groupId), options,
      checkpointLocation, startingOffsets, RealKafkaOptions.failOnDataLoss(params)) {
      override def createReaderFactory(): PartitionReaderFactory = PooledRealReaderFactory
    }
  }

  override def toBatch: Batch = {
    val (starting, ending) = RealKafkaOptions.batchRange(params)
    new KafkaBatch(PooledRealKafkaStrategies.strategy(params), params, RealKafkaOptions.specifiedKafkaParams(params),
      RealKafkaOptions.failOnDataLoss(params), starting, ending, includeHeaders) {
      override def createReaderFactory(): PartitionReaderFactory = PooledRealReaderFactory
    }
  }

  override def toContinuousStream(checkpointLocation: String): ContinuousStream =
    delegate.asInstanceOf[SupportsRead].newScanBuilder(options).build().toContinuousStream(checkpointLocation)
}

/** `spark.read.format("kafka")` (V1 `KafkaRelation`) backed by pooled real `AdminClient` + `KafkaConsumer`. */
private[kafka010] final class PooledRealKafkaRelation(
    override val sqlContext: SQLContext,
    sourceOptions: CaseInsensitiveMap[String],
    failOnDataLoss: Boolean,
    includeHeaders: Boolean,
    startingOffsets: KafkaOffsetRangeLimit,
    endingOffsets: KafkaOffsetRangeLimit)
  extends BaseRelation with TableScan {

  private val pollTimeoutMs: Long = sourceOptions.getOrElse(
    KafkaSourceProvider.CONSUMER_POLL_TIMEOUT,
    (sqlContext.sparkContext.conf.get(NETWORK_TIMEOUT) * 1000L).toString
  ).toLong

  override def schema: StructType = KafkaRecordToRowConverter.kafkaSchema(includeHeaders)

  override def buildScan(): RDD[Row] = {
    val specified = RealKafkaOptions.specifiedKafkaParams(sourceOptions)
    val groupId = KafkaSourceProvider.batchUniqueGroupId(sourceOptions)
    val offsetReader = KafkaOffsetReader.build(PooledRealKafkaStrategies.strategy(sourceOptions),
      KafkaSourceProvider.kafkaParamsForDriver(specified), sourceOptions, driverGroupIdPrefix = s"$groupId-driver")
    val ranges = try offsetReader.getOffsetRangesFromUnresolvedOffsets(startingOffsets, endingOffsets)
    finally offsetReader.close()

    val executorParams = KafkaSourceProvider.kafkaParamsForExecutors(specified, groupId)
    val (headers, failOnLoss, timeoutMs) = (includeHeaders, failOnDataLoss, pollTimeoutMs)
    val rdd = sqlContext.sparkContext.parallelize(ranges, math.max(1, ranges.size)).mapPartitions { it =>
      val converter = new KafkaRecordToRowConverter()
      val toRow = if (headers) converter.toInternalRowWithHeaders else converter.toInternalRowWithoutHeaders
      it.flatMap { range =>
        val records = new PooledRealKafkaRangeReader(range, executorParams, timeoutMs, failOnLoss)
        try records.map(toRow).toVector finally records.close()
      }
    }
    org.apache.spark.sql.sparky.SparkSessionCompat.internalCreateDataFrame(
      sqlContext, rdd.setName("kafka (sparky pooled)"), schema).rdd
  }

  override def toString: String = s"PooledRealKafkaRelation(start=$startingOffsets, end=$endingOffsets)"
}

private[kafka010] object RealKafkaRelation {

  private def field[T](relation: KafkaRelation, name: String): T = {
    val f = classOf[KafkaRelation].getDeclaredField(name)
    f.setAccessible(true)
    f.get(relation).asInstanceOf[T]
  }

  /**
   * Rewrites a real-broker `KafkaRelation` (V1 batch read) when `fastOptions` or `pooledClients`
   * is active. Returns `None` when already tuned (fixed point) or when the address is in-memory.
   */
  def rewrite(relation: KafkaRelation, conf: SQLConf): Option[BaseRelation] = {
    val options = field[CaseInsensitiveMap[String]](relation, "sourceOptions")

    val tunedOpt = RealKafkaOptions.tuneReadOptions(options.originalMap, conf)
    val pooled = RealKafkaOptions.pooledClientsEnabled(conf)
    if (!pooled && tunedOpt.isEmpty) return None

    val effectiveOptions = tunedOpt.map(CaseInsensitiveMap(_)).getOrElse(options)
    val failOnDataLoss   = field[Boolean](relation, "failOnDataLoss")
    val includeHeaders   = field[Boolean](relation, "includeHeaders")
    val startingOffsets  = field[KafkaOffsetRangeLimit](relation, "startingOffsets")
    val endingOffsets    = field[KafkaOffsetRangeLimit](relation, "endingOffsets")

    if (pooled) {
      Some(new PooledRealKafkaRelation(
        relation.sqlContext, effectiveOptions, failOnDataLoss, includeHeaders, startingOffsets, endingOffsets))
    } else {
      val strategy = field[ConsumerStrategy](relation, "strategy")
      val specified = RealKafkaOptions.specifiedKafkaParams(effectiveOptions)
      Some(new KafkaRelation(
        relation.sqlContext, strategy, effectiveOptions, specified, failOnDataLoss, includeHeaders, startingOffsets, endingOffsets))
    }
  }
}
