package com.bitsofbigdata.sparky.iotanalytics

import java.sql.Timestamp

import org.apache.spark.sql.streaming.GroupState

/** One reading of the input topic, after parsing (invalid ones are dropped before). */
final case class Reading(meterNumber: String, readingTimestamp: Timestamp, value: Double, unit: String)

/**
 * Statistics of one meter over every reading seen so far: the state kept per meter, and the
 * output message. On equal values the earlier reading wins (`minAt`, `maxAt`), so the result does
 * not depend on the order of readings within a batch.
 */
final case class MeterStats(
    meterNumber: String,
    readings: Long,
    min: Double,
    minAt: Timestamp,
    max: Double,
    maxAt: Timestamp,
    firstReadingAt: Timestamp,
    lastReadingAt: Timestamp) {

  def add(r: Reading): MeterStats = {
    val t = r.readingTimestamp
    def earlier(a: Timestamp, b: Timestamp) = if (a.before(b)) a else b
    def later(a: Timestamp, b: Timestamp) = if (a.after(b)) a else b
    copy(
      readings = readings + 1,
      min = math.min(min, r.value),
      minAt = if (r.value < min) t else if (r.value == min) earlier(minAt, t) else minAt,
      max = math.max(max, r.value),
      maxAt = if (r.value > max) t else if (r.value == max) earlier(maxAt, t) else maxAt,
      firstReadingAt = earlier(firstReadingAt, t),
      lastReadingAt = later(lastReadingAt, t))
  }
}

object MeterStats {

  def first(r: Reading): MeterStats =
    MeterStats(r.meterNumber, 1, r.value, r.readingTimestamp, r.value, r.readingTimestamp, r.readingTimestamp, r.readingTimestamp)

  /**
   * The state function (`flatMapGroupsWithState`): folds the batch's readings of one meter into its
   * state and emits the new stats. Meters without readings in a batch emit nothing.
   */
  def update(meterNumber: String, readings: Iterator[Reading], state: GroupState[MeterStats]): Iterator[MeterStats] = {
    val updated = readings.foldLeft(state.getOption)((stats, r) => Some(stats.fold(first(r))(_.add(r))))
    updated.foreach(state.update)
    updated.iterator
  }
}
