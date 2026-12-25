package com.bitsofbigdata.sparky.verify.conformance.golden

import java.io.InputStream
import java.net.JarURLConnection
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, StandardCopyOption}

import scala.collection.mutable.ArrayBuffer
import com.bitsofbigdata.sparky.internal.JavaCompat._

import org.apache.spark.sql.SparkSession

/**
 * Spark's golden SQL corpus (`sql-tests/inputs/` in the spark-sql tests jar), parsed the way
 * `SQLQueryTestSuite` / `SQLQueryTestHelper` of Spark 4.2.0 parse it.
 */
object GoldenFiles {

  private val Root = "sql-tests/inputs/"

  /** Python/pandas UDF variants need a Python runtime; the analyzer-only variants are not run here. */
  private val Unsupported = Seq("udf/", "udaf/", "udtf/")

  /**
   * Default selection: joins, aggregates, windows, subqueries, CTEs, set operations, sorting and
   * limits, i.e. the operators the nano rule rewrites around. `all` runs every file.
   */
  val Smoke: Seq[String] = Seq(
    "group-by.sql", "group-analytics.sql", "grouping_set.sql", "having.sql", "count.sql",
    "window.sql", "limit.sql", "order-by-all.sql", "order-by-nulls-ordering.sql",
    "except.sql", "except-all.sql", "intersect-all.sql", "union.sql", "cte.sql", "cte-nested.sql",
    "natural-join.sql", "using-join.sql", "join-empty-relation.sql", "join-lateral.sql", "null-handling.sql",
    "pivot.sql", "percentiles.sql", "subquery/in-subquery/in-joins.sql", "subquery/in-subquery/not-in-joins.sql",
    "subquery/exists-subquery/exists-aggregate.sql", "subquery/scalar-subquery/scalar-subquery-predicate.sql",
    "subquery/scalar-subquery/scalar-subquery-select.sql", "postgreSQL/join.sql", "postgreSQL/window_part1.sql",
    "postgreSQL/aggregates_part1.sql", "postgreSQL/union.sql", "inner-join.sql", "outer-join.sql", "cross-join.sql",
    "random.sql"
  )

  final case class GoldenFile(name: String) {
    def kind: String =
      if (name.startsWith("postgreSQL/")) "pgsql"
      else if (name.startsWith("nonansi/")) "nonansi"
      else if (name.startsWith("timestampNTZ/")) "ntz"
      else "regular"
  }

  final case class Parsed(queries: Seq[String], settings: Seq[(String, String)])

  /** All runnable input files, sorted by name (Spark's own order). */
  lazy val all: Seq[GoldenFile] = {
    val url = Option(getClass.getClassLoader.getResource(Root.stripSuffix("/")))
      .getOrElse(throw new IllegalStateException(s"$Root not on the classpath (spark-sql tests jar missing?)"))
    val jar = url.openConnection().asInstanceOf[JarURLConnection].getJarFile
    jar.entries().asScala.map(_.getName)
      .filter(n => n.startsWith(Root) && n.endsWith(".sql"))
      .map(_.stripPrefix(Root))
      .filterNot(n => Unsupported.exists(n.startsWith))
      .toSeq.sorted.map(GoldenFile.apply)
  }

  /** `smoke`, `all`, or comma-separated name prefixes. */
  def select(selection: String): Seq[GoldenFile] = selection match {
    case "all"   => all
    case "smoke" => all.filter(f => Smoke.contains(f.name))
    case other =>
      val prefixes = other.split(',').map(_.trim).filter(_.nonEmpty)
      all.filter(f => prefixes.exists(f.name.startsWith))
  }

  def read(name: String): String = resource(Root + name)(in => new String(in.readAllBytes(), StandardCharsets.UTF_8))

  private def resource[T](path: String)(f: InputStream => T): T = {
    val in = Option(getClass.getClassLoader.getResourceAsStream(path))
      .getOrElse(throw new IllegalStateException(s"missing resource $path"))
    try f(in) finally in.close()
  }

  // ---- parsing (mirrors SQLQueryTestHelper of Spark 4.2.0)

  private def splitCommentsAndCodes(input: String): (Array[String], Array[String]) =
    input.split("\n").partition { line =>
      val t = line.trim
      t.startsWith("--") && !t.startsWith("--QUERY-DELIMITER") && t != "--DEBUG"
    }

  private def splitWithSemicolon(lines: Seq[String]): Seq[String] =
    lines.mkString("\n").split("(?<=[^\\\\]);").toSeq

  def parse(file: GoldenFile): Parsed = {
    val (comments, code) = splitCommentsAndCodes(read(file.name))
    val imported = comments.filter(_.startsWith("--IMPORT ")).map(_.substring(9).trim).toSeq.flatMap { n =>
      splitCommentsAndCodes(read(n))._2.toSeq
    }
    val allCode = imported ++ code.toSeq
    val raw =
      if (allCode.exists(_.trim.startsWith("--QUERY-DELIMITER"))) {
        val queries = ArrayBuffer.empty[String]
        val other = ArrayBuffer.empty[String]
        var current = ""
        var inside = false
        allCode.foreach { c =>
          if (c.trim.startsWith("--QUERY-DELIMITER-START")) {
            inside = true
            queries ++= splitWithSemicolon(other.toSeq)
            other.clear()
          } else if (c.trim.startsWith("--QUERY-DELIMITER-END")) {
            inside = false
            queries += s"\n${current.stripSuffix(";")}"
            current = ""
          } else if (inside) current += s"\n$c"
          else other += c
        }
        if (other.nonEmpty) queries ++= splitWithSemicolon(other.toSeq)
        queries.toSeq
      } else splitWithSemicolon(allCode)

    val queries = raw.map(_.trim).filter(_.nonEmpty)
      .map(_.split("\n").filterNot(_.startsWith("--")).mkString("\n").trim)
      .filter(_.nonEmpty)
    val settings = comments.toSeq.filter(_.startsWith("--SET ")).map(_.substring(6)).flatMap(_.split(",").toSeq.map { kv =>
      val (k, v) = kv.span(_ != '=')
      k.trim -> v.substring(1).trim
    })
    Parsed(queries, settings)
  }

  // ---- fixture tables (SQLQueryTestSuite.createTestTables)

  def createTestTables(session: SparkSession): Unit = {
    import session.implicits._
    val dataDir = Files.createTempDirectory("golden-test-data")
    def data(name: String): String = {
      val target: Path = dataDir.resolve(name)
      resource(s"test-data/postgresql/$name")(in => Files.copy(in, target, StandardCopyOption.REPLACE_EXISTING))
      target.toString
    }
    val tenkSchema =
      "unique1 int, unique2 int, two int, four int, ten int, twenty int, hundred int, thousand int, " +
        "twothousand int, fivethous int, tenthous int, odd int, even int, stringu1 string, stringu2 string, string4 string"
    def tsv(file: String, schema: String) =
      session.read.format("csv").options(Map("delimiter" -> "\t", "header" -> "false")).schema(schema).load(data(file))

    (1 to 100).map(i => (i, i.toString)).toDF("key", "value").repartition(1).write.format("parquet").saveAsTable("testdata")
    Seq((Seq(1, 2, 3), Seq(Seq(1, 2, 3))), (Seq(2, 3, 4), Seq(Seq(2, 3, 4)))).toDF("arraycol", "nestedarraycol")
      .write.format("parquet").saveAsTable("arraydata")
    Seq(
      Tuple1(Map(1 -> "a1", 2 -> "b1", 3 -> "c1", 4 -> "d1", 5 -> "e1")),
      Tuple1(Map(1 -> "a2", 2 -> "b2", 3 -> "c2", 4 -> "d2")),
      Tuple1(Map(1 -> "a3", 2 -> "b3", 3 -> "c3")),
      Tuple1(Map(1 -> "a4", 2 -> "b4")),
      Tuple1(Map(1 -> "a5"))).toDF("mapcol").write.format("parquet").saveAsTable("mapdata")
    tsv("agg.data", "a int, b float").write.format("parquet").saveAsTable("aggtest")
    tsv("onek.data", tenkSchema).write.format("parquet").saveAsTable("onek")
    tsv("tenk.data", tenkSchema).write.format("parquet").saveAsTable("tenk1")
  }

  /** Tables `pipe-operators.sql` expects (TPC-DS schemas, empty). */
  def tpcdsTables: Map[String, String] = TpcdsSchema.columns
}

private object TpcdsSchema extends org.apache.spark.sql.TPCDSSchema {
  def columns: Map[String, String] = tableColumns
}
