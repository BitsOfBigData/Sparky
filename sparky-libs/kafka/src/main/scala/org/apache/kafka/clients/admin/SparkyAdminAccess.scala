package org.apache.kafka.clients.admin

import org.apache.kafka.clients.admin.internals.CoordinatorKey
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.{KafkaFuture, TopicPartition}

/** Package-private constructors and accessors of kafka-clients' admin results, for sparky-kafka's in-memory `Admin`. */
@com.bitsofbigdata.sparky.InternalApi
object SparkyAdminAccess {

  def listTopicsResult(topics: java.util.Map[String, TopicListing]): ListTopicsResult =
    new ListTopicsResult(KafkaFuture.completedFuture(topics))

  def listConsumerGroupOffsetsResult(
      offsets: Map[String, KafkaFuture[java.util.Map[TopicPartition, OffsetAndMetadata]]]): ListConsumerGroupOffsetsResult = {
    val m = new java.util.HashMap[CoordinatorKey, KafkaFuture[java.util.Map[TopicPartition, OffsetAndMetadata]]]()
    offsets.foreach { case (g, f) => m.put(CoordinatorKey.byGroupId(g), f) }
    new ListConsumerGroupOffsetsResult(m)
  }

  def timestamp(spec: OffsetSpec.TimestampSpec): Long = spec.timestamp()
}
