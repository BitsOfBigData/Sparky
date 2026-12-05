package com.bitsofbigdata.sparky.iothub

import java.sql.Timestamp
import java.time.Instant

import scala.math.BigDecimal.RoundingMode

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._

/**
 * Validation rules for enriched readings. Each rule is a condition that must hold; a reading that
 * breaks any of them is rejected with every broken rule's reason.
 */
object ReadingValidation {

  /** Decimal places a meter reports; finer values are noise from float conversions on devices. */
  val Precision = 3

  /**
   * The typed step before the rules (a `flatMap` over the batch, see [[BatchProcessor]]): rounds
   * `value` to [[Precision]] decimal places.
   *
   * Throws for a value that is not finite: `BigDecimal` has no infinity. The parser lets one
   * through when the JSON number is larger than a double (`1e400` is valid JSON; Jackson reads it
   * as `Infinity`). [[ErrorReporter]] catches it and sends the reading to the error topic.
   */
  def normalize(r: ReadingMessage): ReadingMessage =
    r.copy(value = r.value.map(v => BigDecimal(v).setScale(Precision, RoundingMode.HALF_UP).toDouble))

  final case class Rule(reason: String, holds: Column)

  /** `column` must not be less than `min` (null is left to [[notNull]]). */
  def notLessThan(column: String, min: Double): Rule =
    Rule(s"$column must not be less than $min", col(column).isNull || col(column) >= min)

  def notNull(column: String): Rule = Rule(s"$column is required", col(column).isNotNull)

  def notAfter(column: String, latest: Instant): Rule =
    Rule(s"$column must not be in the future", col(column) <= lit(Timestamp.from(latest)))

  /** The meter must exist in the meters table (the enrichment join sets `meterKnown`). */
  val knownMeter: Rule = Rule("unknown meter", col("meterKnown"))

  def rules(latestAllowed: Instant): Seq[Rule] =
    Seq(knownMeter, notNull("value"), notLessThan("value", 0), notAfter("readingTimestamp", latestAllowed))

  val ReasonColumn = "rejectionReason"

  /** Adds [[ReasonColumn]]: the broken rules' reasons joined with "; ", or null when the reading is valid. */
  def withRejectionReason(readings: DataFrame, rules: Seq[Rule]): DataFrame = {
    val reasons = concat_ws("; ", rules.map(r => when(!coalesce(r.holds, lit(false)), lit(r.reason))): _*)
    readings.withColumn(ReasonColumn, when(reasons =!= "", reasons))
  }
}
