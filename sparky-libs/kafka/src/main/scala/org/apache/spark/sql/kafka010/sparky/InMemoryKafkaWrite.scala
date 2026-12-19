package org.apache.spark.sql.kafka010.sparky

import java.{util => ju}
import java.util.concurrent.ExecutionException

import com.bitsofbigdata.sparky.internal.JavaCompat._

import com.bitsofbigdata.sparky.SparkyExtensions
import org.apache.kafka.clients.producer.{Producer, ProducerRecord}
import org.apache.kafka.common.header.Header
import org.apache.kafka.common.header.internals.RecordHeader
import org.apache.spark.sql.{AnalysisException, DataFrame, SaveMode, SQLContext}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Cast, UnsafeProjection}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.apache.spark.sql.connector.write.{BatchWrite, DataWriter, DataWriterFactory, PhysicalWriteInfo, Write, WriterCommitMessage}
import org.apache.spark.sql.connector.write.streaming.{StreamingDataWriterFactory, StreamingWrite}
import org.apache.spark.sql.kafka010._
import org.apache.spark.sql.sources.{BaseRelation, CreatableRelationProvider, Filter}
import org.apache.spark.sql.types.{BinaryType, StructType}

/**
 * Writes rows to the in-memory broker. Rows become records exactly as in Spark's `KafkaRowWriter`
 * (same expressions for topic, key, value, headers, partition); the send is synchronous, so a
 * record is stored when `write` returns.
 */
private[kafka010] final class InMemoryKafkaDataWriter(
    topic: Option[String],
    producerParams: ju.Map[String, Object],
    inputSchema: Seq[Attribute]) extends DataWriter[InternalRow] {

  private val projection = UnsafeProjection.create(Seq(
    KafkaWriter.topicExpression(inputSchema, topic),
    Cast(KafkaWriter.keyExpression(inputSchema), BinaryType),
    Cast(KafkaWriter.valueExpression(inputSchema), BinaryType),
    KafkaWriter.headersExpression(inputSchema),
    KafkaWriter.partitionExpression(inputSchema)), inputSchema)

  private var producer: Producer[Array[Byte], Array[Byte]] = _

  override def write(row: InternalRow): Unit = {
    if (producer == null) producer = SparkyExtensions.InMemoryKafka.createProducer[Array[Byte], Array[Byte]](producerParams)
    val r = projection(row)
    val topicName = r.getUTF8String(0)
    if (topicName == null) throw KafkaSparkCompat.nullTopicInData()
    val partition: Integer = if (r.isNullAt(4)) null else r.getInt(4)
    val headers: java.lang.Iterable[Header] =
      if (r.isNullAt(3)) null
      else {
        val array = r.getArray(3)
        (0 until array.numElements()).map { i =>
          if (array.isNullAt(i)) throw new IllegalArgumentException("Header entry at index " + i + " cannot be null")
          val h = array.getStruct(i, 2)
          if (h.isNullAt(0)) throw new IllegalArgumentException("Header key at index " + i + " cannot be null")
          new RecordHeader(h.getUTF8String(0).toString, if (h.isNullAt(1)) null else h.getBinary(1)): Header
        }.asJava
      }
    val record = new ProducerRecord[Array[Byte], Array[Byte]](topicName.toString, partition, null, r.getBinary(1), r.getBinary(2), headers)
    try producer.send(record).get()
    catch { case e: ExecutionException => throw e.getCause }
  }

  override def commit(): WriterCommitMessage = InMemoryKafkaWrite.Committed

  override def abort(): Unit = ()

  override def close(): Unit = if (producer != null) { producer.close(); producer = null }
}

private[kafka010] final case class InMemoryWriterFactory(topic: Option[String], producerParams: ju.Map[String, Object], schema: StructType)
  extends DataWriterFactory with StreamingDataWriterFactory {

  override def createWriter(partitionId: Int, taskId: Long): DataWriter[InternalRow] =
    new InMemoryKafkaDataWriter(topic, producerParams, DataTypeUtils.toAttributes(schema))

  override def createWriter(partitionId: Int, taskId: Long, epochId: Long): DataWriter[InternalRow] =
    createWriter(partitionId, taskId)
}

/** `KafkaWrite` on the in-memory broker: batch (V2) and streaming writes. */
private[kafka010] final case class InMemoryKafkaWrite(topic: Option[String], producerParams: ju.Map[String, Object], schema: StructType)
  extends Write {

  override def description(): String = "Kafka (sparky in-memory)"

  override def toBatch: BatchWrite = new BatchWrite {
    override def createBatchWriterFactory(info: PhysicalWriteInfo): DataWriterFactory = InMemoryWriterFactory(topic, producerParams, schema)
    override def commit(messages: Array[WriterCommitMessage]): Unit = ()
    override def abort(messages: Array[WriterCommitMessage]): Unit = ()
  }

  override def toStreaming: StreamingWrite = new StreamingWrite {
    override def createStreamingWriterFactory(info: PhysicalWriteInfo): StreamingDataWriterFactory =
      InMemoryWriterFactory(topic, producerParams, schema)
    override def useCommitCoordinator(): Boolean = false
    override def commit(epochId: Long, messages: Array[WriterCommitMessage]): Unit = ()
    override def abort(epochId: Long, messages: Array[WriterCommitMessage]): Unit = ()
  }
}

private[kafka010] object InMemoryKafkaWrite {
  case object Committed extends WriterCommitMessage
}

/** `df.write.format("kafka").save()` (Spark's V1 path) on the in-memory broker. */
private[kafka010] object InMemoryKafkaV1Write extends CreatableRelationProvider {

  override def createRelation(sqlContext: SQLContext, mode: SaveMode, parameters: Map[String, String], data: DataFrame): BaseRelation = {
    mode match {
      case SaveMode.Overwrite | SaveMode.Ignore =>
        throw new AnalysisException(errorClass = "_LEGACY_ERROR_TEMP_3081",
          messageParameters = Map("mode" -> mode.toString, "append" -> SaveMode.Append.toString,
            "errorIfExists" -> SaveMode.ErrorIfExists.toString))
      case _ =>
    }
    val params = CaseInsensitiveMap(parameters)
    val topic = params.get(KafkaSourceProvider.TOPIC_OPTION_KEY).map(_.trim)
    val producerParams = KafkaSourceProvider.kafkaParamsForProducer(params)
    val attributes = data.queryExecution.analyzed.output
    KafkaVersionCompat.validateQuery(attributes, producerParams, topic)
    data.queryExecution.toRdd.foreachPartition { rows =>
      val writer = new InMemoryKafkaDataWriter(topic, producerParams, attributes)
      try { rows.foreach(writer.write); writer.commit() } finally writer.close()
    }
    new BaseRelation {
      override def sqlContext: SQLContext = unsupported
      override def schema: StructType = unsupported
      override def needConversion: Boolean = unsupported
      override def sizeInBytes: Long = unsupported
      override def unhandledFilters(filters: Array[Filter]): Array[Filter] = unsupported
      private def unsupported = throw new UnsupportedOperationException("BaseRelation from Kafka write operation is not usable.")
    }
  }
}
