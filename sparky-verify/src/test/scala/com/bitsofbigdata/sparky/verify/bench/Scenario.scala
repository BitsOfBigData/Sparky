package com.bitsofbigdata.sparky.verify.bench

import java.nio.charset.StandardCharsets
import java.security.MessageDigest

import com.bitsofbigdata.sparky.SparkyComponents
import org.apache.spark.sql.SparkSession

/** One benchmarked pipeline, graded against ground truth computed in plain Scala. */
trait Scenario {
  /** Creates fixtures that exist before the first batch (tables etc.); not part of a batch. */
  def setup(): Unit

  /** One pipeline run, i.e. what the code under test does in one typical test. */
  def runBatch(i: Int): Unit

  /** (checksum of what the engine produced, checksum of the ground truth). */
  def checksums(): (String, String)

  /** Rows behind the checksum (target table rows or collected result rows). */
  def expectedRows: Int
}

/** A scenario family: how to build it and how to describe it in reports. */
final case class ScenarioKind(
    name: String,
    component: Option[SparkyComponents],
    pipeline: String,
    sizes: Preset => String,
    create: (SparkSession, String, Preset) => Scenario) {
  def usesDelta: Boolean   = component.contains(SparkyComponents.DELTA_LAKE)
  def usesIceberg: Boolean = component.contains(SparkyComponents.ICEBERG)
}

object Scenarios {

  val enrichMerge: ScenarioKind = ScenarioKind(
    "enrich-merge",
    component = Some(SparkyComponents.DELTA_LAKE),
    "input (Seq.toDF) -> join Delta `devices` -> join Delta `sites` -> MERGE (update + insert) into Delta `target`",
    p => s"input ${p.input}, devices ${p.devices}, sites ${p.sites}, target ${p.target}",
    (spark, base, preset) => new EnrichMerge(spark, base, preset))

  val enrichMergeIceberg: ScenarioKind = ScenarioKind(
    "enrich-merge-iceberg",
    component = Some(SparkyComponents.ICEBERG),
    "input (Seq.toDF) -> join Iceberg `devices` -> join Iceberg `sites` -> MERGE (update + insert) into Iceberg `target`",
    p => s"input ${p.input}, devices ${p.devices}, sites ${p.sites}, target ${p.target}",
    (spark, base, preset) => new EnrichMergeIceberg(spark, base, preset))

  val windowAgg: ScenarioKind = ScenarioKind(
    "window-agg",
    component = None,
    "readings (Seq.toDF) -> join devices (Seq.toDF) -> window (row_number, running sum, lag) -> " +
      "groupBy + 5 aggregates -> orderBy -> collect; no table format, no files",
    p => s"readings ${WindowAgg.readings(p)}, devices ${p.devices}, sites ${p.sites}",
    (spark, _, preset) => new WindowAgg(spark, preset))

  val all: Seq[ScenarioKind] = Seq(enrichMerge, enrichMergeIceberg, windowAgg)

  def byName(n: String): ScenarioKind =
    all.find(_.name == n).getOrElse(throw new IllegalArgumentException(s"unknown scenario '$n'"))

  def md5(lines: Seq[String]): String =
    MessageDigest.getInstance("MD5").digest(lines.mkString("\n").getBytes(StandardCharsets.UTF_8))
      .map("%02x".format(_)).mkString
}
