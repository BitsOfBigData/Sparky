package com.bitsofbigdata.sparky.iothub

import java.nio.charset.StandardCharsets
import java.time.Instant
import java.time.format.DateTimeParseException

import scala.util.control.NonFatal

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}

/**
 * JSON -> [[IotMessage]], one function per topic (used as `map` functions on the Kafka streams).
 * Never throws: anything that cannot be read becomes a [[MalformedMessage]] with the reason.
 *
 *  - devices:  `{"meterNumber","deviceId","location","meterType","active","updatedAt"}`
 *  - readings: `{"meterNumber","readingTimestamp","value","unit"}` (`value`, `unit` optional)
 *
 * Timestamps are ISO-8601 instants (`2026-11-27T10:15:00Z`).
 */
object MessageParser {

  private val mapper = new ObjectMapper()

  private final class FieldError(message: String) extends RuntimeException(message)

  def parseMeter(r: KafkaRecord): IotMessage = parse(r) { json =>
    MeterMessage(
      meterNumber = text(json, "meterNumber"),
      deviceId = text(json, "deviceId"),
      location = optionalText(json, "location").getOrElse(""),
      meterType = optionalText(json, "meterType").getOrElse("unknown"),
      active = Option(json.get("active")).filterNot(_.isNull).forall(_.asBoolean(true)),
      updatedAt = instant(json, "updatedAt"),
      topic = r.topic, ingressTimestamp = r.timestamp.toInstant, partition = r.partition, offset = r.offset)
  }

  def parseReading(r: KafkaRecord): IotMessage = parse(r) { json =>
    ReadingMessage(
      meterNumber = text(json, "meterNumber"),
      readingTimestamp = instant(json, "readingTimestamp"),
      value = Option(json.get("value")).filterNot(_.isNull).map { v =>
        if (!v.isNumber) throw new FieldError("field 'value' is not a number")
        v.asDouble()
      },
      unit = optionalText(json, "unit"),
      topic = r.topic, ingressTimestamp = r.timestamp.toInstant, partition = r.partition, offset = r.offset)
  }

  private def parse(r: KafkaRecord)(read: JsonNode => IotMessage): IotMessage = {
    val payload = Option(r.value).map(new String(_, StandardCharsets.UTF_8)).getOrElse("")
    def malformed(reason: String) =
      MalformedMessage(payload, reason, r.topic, r.timestamp.toInstant, r.partition, r.offset)
    try {
      val json = mapper.readTree(payload)
      if (json == null || !json.isObject) malformed("payload is not a JSON object")
      else read(json)
    } catch {
      case e: FieldError => malformed(e.getMessage)
      case NonFatal(e)   => malformed(s"invalid JSON: ${e.getClass.getSimpleName}")
    }
  }

  private def optionalText(json: JsonNode, field: String): Option[String] =
    Option(json.get(field)).filterNot(_.isNull).map(_.asText()).filter(_.nonEmpty)

  private def text(json: JsonNode, field: String): String =
    optionalText(json, field).getOrElse(throw new FieldError(s"missing field '$field'"))

  private def instant(json: JsonNode, field: String): Instant =
    try Instant.parse(text(json, field))
    catch { case _: DateTimeParseException => throw new FieldError(s"field '$field' is not an ISO-8601 instant") }
}
