package org.apache.spark.sql.kafka010.sparky

import java.{util => ju}

import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.kafka010.KafkaWriter

object KafkaVersionCompat {
  val retryBackoffMaxMsConfig: Option[String] = Some("retry.backoff.max.ms")

  def validateQuery(
      attributes: Seq[Attribute],
      producerParams: ju.Map[String, Object],
      topic: Option[String]): Unit =
    KafkaWriter.validateQuery(attributes, topic)
}
