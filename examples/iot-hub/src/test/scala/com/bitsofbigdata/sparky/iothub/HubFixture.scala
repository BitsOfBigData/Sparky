package com.bitsofbigdata.sparky.iothub

import java.time.Instant

import scala.collection.mutable.ArrayBuffer

import com.fasterxml.jackson.databind.JsonNode
import org.apache.spark.sql.DataFrame

/** A hub under test: send meters and readings, run the streaming query, look at its outputs. */
trait HubFixture {
  def config: IotHubConfig
  def reports: ArrayBuffer[BatchReport]

  /** `updatedAt` default: `at(0)`. */
  def meter(number: String, location: String = "Gdansk", updatedAt: Instant = null, deviceId: String = null,
      meterType: String = "electricity", ingressAt: Instant = null): Unit
  def reading(number: String, timestamp: Instant, value: Double, unit: String = "kWh", ingressAt: Instant = null): Unit
  def sendDevice(key: String, json: String, ingressAt: Instant = null): Unit
  def sendReading(key: String, json: String, ingressAt: Instant = null): Unit

  /** Runs the streaming query until everything sent so far is processed; returns this run's reports. */
  def run(): Seq[BatchReport]
  /** One run that must have produced exactly one non-empty batch. */
  def runBatch(): BatchReport

  def meters: DataFrame
  def readings: DataFrame
  def lastReadings: DataFrame
  def rejected: DataFrame
  /** Messages on the output topic, oldest first, as JSON. */
  def published: Seq[JsonNode]
  /** Messages on the error topic, oldest first, as JSON. */
  def errors: Seq[JsonNode]
  def lastReading(number: String): (Instant, Double, Int)
  /** (readingTimestamp, value, version) rows of a meter in `readings`, ordered. */
  def versions(number: String): Seq[(Instant, Double, Int)]
}
