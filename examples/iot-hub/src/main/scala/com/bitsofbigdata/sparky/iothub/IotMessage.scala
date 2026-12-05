package com.bitsofbigdata.sparky.iothub

import java.time.Instant

import org.apache.spark.sql.{Encoder, Encoders}

/**
 * Every message read from Kafka, whichever topic it came from. The two streams are deserialized into
 * this one type (Kryo-encoded, see [[IotMessage.encoder]]) so they can be unioned into one stream.
 */
sealed trait IotMessage extends Serializable {
  def topic: String
  /** Kafka record timestamp: when the message reached the hub. */
  def ingressTimestamp: Instant
  def partition: Int
  def offset: Long
}

/** A meter (device) and its details, from the `devices` topic. Upserted by `meterNumber`. */
final case class MeterMessage(
    meterNumber: String,
    deviceId: String,
    location: String,
    meterType: String,
    active: Boolean,
    updatedAt: Instant,
    topic: String,
    ingressTimestamp: Instant,
    partition: Int,
    offset: Long) extends IotMessage

/** One reading of a meter, from the `readings` topic. `value` is optional so validation can reject it. */
final case class ReadingMessage(
    meterNumber: String,
    readingTimestamp: Instant,
    value: Option[Double],
    unit: Option[String],
    topic: String,
    ingressTimestamp: Instant,
    partition: Int,
    offset: Long) extends IotMessage

/** A record that could not be deserialized (invalid JSON, missing or malformed fields). */
final case class MalformedMessage(
    payload: String,
    reason: String,
    topic: String,
    ingressTimestamp: Instant,
    partition: Int,
    offset: Long) extends IotMessage

object IotMessage {
  /** Kryo: one binary column, works for every subtype of the sealed trait. */
  implicit val encoder: Encoder[IotMessage] = Encoders.kryo[IotMessage]
}

/** The columns of a Kafka record the hub uses. */
final case class KafkaRecord(topic: String, value: Array[Byte], timestamp: java.sql.Timestamp, partition: Int, offset: Long)
