package com.bitsofbigdata.sparky.testkit

import scala.collection.mutable
import com.bitsofbigdata.sparky.internal.JavaCompat._

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}

/**
 * DataFrame assertions with readable failures, as plain functions that throw `AssertionError`
 * (reported as a failure by ScalaTest, JUnit, MUnit, specs2, ...). Rows are compared as multisets
 * unless `ignoreOrder = false`; values are normalized first (arrays/binary as sequences, decimals by
 * value, NaN equal to NaN, maps order-independent), so the comparison means "same data".
 *
 * {{{
 *   import com.bitsofbigdata.sparky.testkit.DataFrameAssertions._
 *   assertRows(MyJob.dedup(input))(Row(1), Row(2))
 * }}}
 */
@com.bitsofbigdata.sparky.Experimental
object DataFrameAssertions {

  /** Same schema (names and types; nullability only if `checkNullability`) and same rows. */
  def assertDataFrameEquals(
      actual: DataFrame,
      expected: DataFrame,
      ignoreOrder: Boolean = true,
      checkNullability: Boolean = false): Unit =
    DataFrameDiff.dataFrames(actual, expected, ignoreOrder, checkNullability).foreach(fail)

  /** `df` contains exactly `expected` (in any order unless `ignoreOrder = false`). */
  def assertRows(df: DataFrame, ignoreOrder: Boolean = true)(expected: Row*): Unit =
    DataFrameDiff.rows(df.collect().toSeq, expected, ignoreOrder, df.schema).foreach(fail)

  /** `df` contains no rows. */
  def assertEmpty(df: DataFrame): Unit =
    assertRows(df)()

  /** `df` contains exactly `expected` rows. */
  def assertCount(df: DataFrame, expected: Long): Unit = {
    val actual = df.count()
    if (actual != expected) fail(s"expected $expected row(s), got $actual (schema ${df.schema.toDDL})")
  }

  /** `df`'s schema equals the DDL (e.g. `"id INT, name STRING"`); nullability only if `checkNullability`. */
  def assertSchema(df: DataFrame, ddl: String, checkNullability: Boolean = false): Unit =
    DataFrameDiff.schemas(df.schema, StructType.fromDDL(ddl), checkNullability).foreach(fail)

  private def fail(message: String): Nothing = throw new AssertionError(message)
}

/**
 * The comparisons behind [[DataFrameAssertions]] and the JUnit `SparkyAssertions`: each returns
 * the failure message, or `None` when the two sides are equal.
 */
@com.bitsofbigdata.sparky.Experimental
object DataFrameDiff {

  def dataFrames(actual: DataFrame, expected: DataFrame, ignoreOrder: Boolean, checkNullability: Boolean): Option[String] =
    schemas(actual.schema, expected.schema, checkNullability)
      .orElse(rows(actual.collect().toSeq, expected.collect().toSeq, ignoreOrder, actual.schema))

  def schemas(actual: StructType, expected: StructType, checkNullability: Boolean): Option[String] = {
    val (a, e) = if (checkNullability) (actual, expected) else (nullable(actual), nullable(expected))
    if (a != e) Some(s"schemas differ\n  actual:   ${actual.toDDL}\n  expected: ${expected.toDDL}") else None
  }

  def rows(actual: Seq[Row], expected: Seq[Row], ignoreOrder: Boolean, schema: StructType): Option[String] = {
    val a = actual.map(normalize)
    val e = expected.map(normalize)
    if (ignoreOrder) {
      val missing = multisetDiff(e, a)
      val extra = multisetDiff(a, e)
      if (missing.isEmpty && extra.isEmpty) None
      else {
        val showTypes = missing.map(show(_, typed = false)) == extra.map(show(_, typed = false))
        Some(
          s"rows differ (${actual.size} actual, ${expected.size} expected; schema ${schema.toDDL})\n" +
            render("missing (expected, not in actual)", missing, showTypes) +
            render("unexpected (in actual, not expected)", extra, showTypes))
      }
    } else {
      val firstDiff = a.zip(e).indexWhere { case (x, y) => x != y }
      if (firstDiff >= 0) {
        val showTypes = show(a(firstDiff), typed = false) == show(e(firstDiff), typed = false)
        Some(s"rows differ at position $firstDiff\n  actual:   ${show(a(firstDiff), showTypes)}\n  expected: ${show(e(firstDiff), showTypes)}")
      }
      else if (a.size != e.size) Some(s"row counts differ: ${a.size} actual, ${e.size} expected")
      else None
    }
  }

  private case object NaN { override def toString = "NaN" }

  private[testkit] def normalize(v: Any): Any = v match {
    case null                          => null
    case r: Row                        => r.toSeq.map(normalize).toVector
    case d: Double if d.isNaN          => NaN
    case f: Float if f.isNaN           => NaN
    case d: java.math.BigDecimal       => BigDecimal(d.stripTrailingZeros())
    case d: BigDecimal                 => BigDecimal(d.bigDecimal.stripTrailingZeros())
    case b: Array[Byte]                => b.toVector
    case a: Array[_]                   => a.toVector.map(normalize)
    case m: scala.collection.Map[_, _] => m.map { case (k, x) => normalize(k) -> normalize(x) }.toMap
    case m: java.util.Map[_, _]        => m.asScala.map { case (k, x) => normalize(k) -> normalize(x) }.toMap
    case s: scala.collection.Seq[_]    => s.toVector.map(normalize)
    case l: java.util.List[_]          => l.asScala.toVector.map(normalize)
    case other                         => other
  }

  private[testkit] def multisetDiff(from: Seq[Any], remove: Seq[Any]): Seq[Any] = {
    val counts = mutable.HashMap.empty[Any, Int]
    remove.foreach(r => counts(r) = counts.getOrElse(r, 0) + 1)
    from.filter { r =>
      counts.get(r) match {
        case Some(n) if n > 0 => counts(r) = n - 1; false
        case _                => true
      }
    }
  }

  private def show(v: Any, typed: Boolean): String = v match {
    case null                         => "null"
    case s: Vector[_]                 => s.map(show(_, typed)).mkString("[", ", ", "]")
    case m: Map[_, _]                 => m.map { case (k, x) => s"${show(k, typed)} -> ${show(x, typed)}" }.mkString("{", ", ", "}")
    case s: String                    => "\"" + s + "\""
    case other if typed               => s"$other (${other.getClass.getSimpleName})"
    case other                        => other.toString
  }

  private def render(title: String, rows: Seq[Any], typed: Boolean): String =
    if (rows.isEmpty) ""
    else {
      val shown = rows.take(20).map(r => s"    ${show(r, typed)}").mkString("\n")
      val more = if (rows.size > 20) s"\n    ... ${rows.size - 20} more" else ""
      s"  $title: ${rows.size}\n$shown$more\n"
    }

  private[testkit] def nullable(t: StructType): StructType = nullableType(t).asInstanceOf[StructType]

  private def nullableType(t: DataType): DataType = t match {
    case s: StructType => StructType(s.fields.map(f => f.copy(dataType = nullableType(f.dataType), nullable = true)))
    case a: ArrayType  => ArrayType(nullableType(a.elementType), containsNull = true)
    case m: MapType    => MapType(nullableType(m.keyType), nullableType(m.valueType), valueContainsNull = true)
    case other         => other
  }
}
