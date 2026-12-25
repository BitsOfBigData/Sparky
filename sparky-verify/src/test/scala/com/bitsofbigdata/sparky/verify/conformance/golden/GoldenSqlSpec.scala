package com.bitsofbigdata.sparky.verify.conformance.golden

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

import com.bitsofbigdata.sparky.{SparkyConf, SparkyGuard}
import com.bitsofbigdata.sparky.verify.conformance.{CompatSession, Mode}
import org.apache.spark.{SparkException, SparkThrowable}
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.execution.{HiveResult, SQLExecution}
import org.apache.spark.sql.execution.command.{DescribeColumnCommand, DescribeCommandBase}
import org.apache.spark.sql.internal.SQLConf
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/**
 * Spark's golden SQL corpus, differential: every query runs with stock settings and with nano
 * settings in the same session, and the results must be equal: same schema and same rows
 * (normalized like `SQLQueryTestSuite`: Hive-style strings, sorted unless the query is sorted),
 * or the same error class. Commands (DDL, INSERT, SET, EXPLAIN, ...) run once, with stock
 * settings, so both modes see the same table state.
 *
 * Classification of differences:
 *  - `float`: equal after rounding decimals to 9 significant digits (summation order differs
 *    between 4 partitions and 1);
 *  - `nondeterministic`: the query uses something whose result legitimately depends on
 *    partitioning or time (rand, uuid, collect_list order, LIMIT without ORDER BY, ...);
 *  - anything else fails the file.
 *
 * Selection: `-Dsparky.golden=smoke|all|<prefixes>` (env SPARKY_GOLDEN in sbt).
 * Report: `target/compat/golden-<selection>.md`.
 */
class GoldenSqlSpec extends AnyFunSuite with BeforeAndAfterAll {
  import GoldenSqlSpec._

  private val selection = sys.props.getOrElse("sparky.golden", "smoke")

  override def withFixture(test: NoArgTest): org.scalatest.Outcome = {
    assume(com.bitsofbigdata.sparky.verify.VerifyEnv.profile.nonEmpty, "nothing to compare in the stock JVM")
    super.withFixture(test)
  }
  private lazy val spark: SparkSession = CompatSession.spark
  private val results = ArrayBuffer.empty[FileResult]

  override def beforeAll(): Unit = if (com.bitsofbigdata.sparky.verify.VerifyEnv.profile.nonEmpty) {
    GoldenFiles.createTestTables(spark)
    SparkyGuard.clear()
  }

  override def afterAll(): Unit = if (results.nonEmpty) writeReport()

  GoldenFiles.select(selection).foreach { file =>
    test(file.name) {
      val r = runFile(file)
      results.synchronized(results += r)
      val failures = r.queries.filter(_.verdict == Verdict.Mismatch)
      assert(failures.isEmpty, failures.map(_.describe).mkString(s"${failures.size} mismatching queries:\n", "\n", ""))
    }
  }

  private def newSession(file: GoldenFiles.GoldenFile): SparkSession = {
    val s = spark.newSession()
    file.kind match {
      case "pgsql" =>
        s.udf.register("booleq", (b1: Boolean, b2: Boolean) => b1 == b2)
        s.udf.register("boolne", (b1: Boolean, b2: Boolean) => b1 != b2)
        s.udf.register("vol", (v: String) => v)
        s.conf.set(SQLConf.ANSI_ENABLED.key, "true")
        s.conf.set(SQLConf.LEGACY_INTERVAL_ENABLED.key, "true")
      case "nonansi" => s.conf.set(SQLConf.ANSI_ENABLED.key, "false")
      case "ntz"     => s.conf.set(SQLConf.TIMESTAMP_TYPE.key, "TIMESTAMP_NTZ")
      case _         => s.conf.set(SQLConf.ANSI_ENABLED.key, "true")
    }
    s
  }

  private def runFile(file: GoldenFiles.GoldenFile): FileResult = {
    val parsed = GoldenFiles.parse(file)
    val session = newSession(file)
    parsed.settings.foreach { case (k, v) => session.sql(s"set $k=$v") }
    if (file.name == "pipe-operators.sql") {
      GoldenFiles.tpcdsTables.foreach { case (name, schema) =>
        session.sql(s"DROP TABLE IF EXISTS $name")
        session.sql(s"CREATE TABLE `$name` ($schema) USING parquet")
      }
    }
    val started = System.nanoTime()
    val queries = parsed.queries.map(q => runQuery(session, q))
    val tookMs = (System.nanoTime() - started) / 1000000
    FileResult(file.name, queries, tookMs, queries.map(_.guardEvents.size.toLong).sum)
  }

  /** Commands, SQL scripts and unparsable statements (same error in both modes) run once. */
  private def isCommand(session: SparkSession, sql: String): Boolean =
    try {
      val plan = session.sessionState.sqlParser.parsePlan(sql)
      plan.isInstanceOf[Command] || plan.getClass.getSimpleName.startsWith("Compound")
    } catch { case NonFatal(_) => true }

  private def runQuery(session: SparkSession, sql: String): QueryResult =
    if (isCommand(session, sql)) {
      // Not inside withMode: a file's own SET of a key nano also uses must stick for stock mode.
      session.conf.set(SparkyConf.SingleStageEnabled, "false")
      execute(session, sql, collectStats = false)
      session.conf.set(SparkyConf.SingleStageEnabled, "false") // also after RESET
      QueryResult(sql, Verdict.Command, None, None, 0, 0)
    } else {
      val (stock, stockMs) = timed(CompatSession.withMode(session, Mode.Stock)(execute(session, sql, collectStats = false)))
      if (stock.executedCommand) return QueryResult(sql, Verdict.Command, None, None, 0, 0) // e.g. EXECUTE IMMEDIATE 'CREATE ...'
      val (nano, nanoMs) = timed(CompatSession.withMode(session, Mode.Profile)(execute(session, sql, collectStats = true)))
      val verdict =
        if (stock.outcome == nano.outcome) Verdict.Equal
        else if (stock.outcome.roundedFloats == nano.outcome.roundedFloats) Verdict.Float
        else if (Nondeterministic.findFirstIn(sql).isDefined) Verdict.Nondeterministic
        else Verdict.Mismatch
      QueryResult(sql, verdict, Some(stock.outcome), Some(nano.outcome), stockMs, nanoMs, nano.multiStageJobs,
        nano.guardEvents)
    }

  private def timed[T](body: => T): (T, Long) = {
    val t0 = System.nanoTime()
    val r = body
    (r, (System.nanoTime() - t0) / 1000000)
  }

  /** Runs one statement; in nano mode also counts jobs that needed more than one stage. */
  private def execute(session: SparkSession, sql: String, collectStats: Boolean): Execution = {
    val before = if (collectStats) Some(CompatSession.stats.snapshot()) else None
    if (collectStats) SparkyGuard.clear()
    var executedCommand = false
    val outcome =
      try {
        val df = session.sql(sql)
        executedCommand = df.queryExecution.commandExecuted.isInstanceOf[CommandResult]
        val schema = df.schema.catalogString
        val qe = df.queryExecution
        val answer = SQLExecution.withNewExecutionId(qe, Some(sql))(HiveResult.hiveResultString(qe.executedPlan))
        Outcome.Rows(schema, if (isSemanticallySorted(qe.analyzed)) answer else answer.sorted)
      } catch {
        case NonFatal(e) => Outcome.Error(errorKey(e))
      }
    val multiStage = before.map { b =>
      (CompatSession.stats.snapshot() - b).multiStageJobs
    }.getOrElse(0L)
    Execution(outcome, multiStage, if (collectStats) SparkyGuard.recentEvents else Nil, executedCommand)
  }

  private def writeReport(): Unit = {
    val dir = Paths.get(com.bitsofbigdata.sparky.verify.VerifyEnv.reportDir.toString)
    Files.createDirectories(dir)
    val all = results.toSeq.sortBy(_.file)
    val qs = all.flatMap(_.queries)
    def count(v: Verdict) = qs.count(_.verdict == v)
    val compared = qs.filter(_.verdict != Verdict.Command)
    val sb = new StringBuilder
    sb.append(s"# Golden SQL corpus: stock vs nano (`$selection`)\n\n")
    sb.append(s"Spark ${org.apache.spark.SPARK_VERSION}, ${all.size} files, ${qs.size} statements " +
      s"(${count(Verdict.Command)} commands run once).\n\n")
    sb.append("| verdict | queries |\n|---|---:|\n")
    Seq(Verdict.Equal, Verdict.Float, Verdict.Nondeterministic, Verdict.Mismatch).foreach(v => sb.append(s"| $v | ${count(v)} |\n"))
    sb.append(s"\nQuery time (both modes in one local[4] JVM): stock ${compared.map(_.stockMs).sum} ms, " +
      s"nano ${compared.map(_.nanoMs).sum} ms.\n")
    sb.append(s"Nano-mode queries with jobs of more than one stage: ${compared.count(_.multiStageJobs > 0)}; " +
      s"SingleStageRule guard events: ${all.map(_.guardEvents).sum}.\n")
    sb.append("\n## Files\n\n| file | statements | equal | float | nondeterministic | mismatch | multi-stage | ms |\n|---|---:|---:|---:|---:|---:|---:|---:|\n")
    all.foreach { f =>
      def c(v: Verdict) = f.queries.count(_.verdict == v)
      sb.append(s"| ${f.file} | ${f.queries.size} | ${c(Verdict.Equal)} | ${c(Verdict.Float)} | ${c(Verdict.Nondeterministic)} | " +
        s"${c(Verdict.Mismatch)} | ${f.queries.count(_.multiStageJobs > 0)} | ${f.tookMs} |\n")
    }
    def section(title: String, items: Seq[(String, QueryResult)]): Unit = if (items.nonEmpty) {
      sb.append(s"\n## $title\n")
      items.foreach { case (file, q) => sb.append(s"\n### $file\n\n```\n${q.describe}\n```\n") }
    }
    section("Mismatches", all.flatMap(f => f.queries.filter(_.verdict == Verdict.Mismatch).map(f.file -> _)))
    section("Nondeterministic differences", all.flatMap(f => f.queries.filter(_.verdict == Verdict.Nondeterministic).map(f.file -> _)))
    section("SingleStageRule guard events (original plan kept)", all.flatMap(f => f.queries.filter(_.guardEvents.nonEmpty).map(f.file -> _)))
    section("Multi-stage jobs in nano mode", all.flatMap(f => f.queries.filter(_.multiStageJobs > 0).map(f.file -> _)).take(50))
    val out = dir.resolve(s"golden-${selection.replaceAll("[^A-Za-z0-9_-]", "_")}.md")
    Files.write(out, sb.toString.getBytes(StandardCharsets.UTF_8))
    info(s"report: $out")
  }
}

object GoldenSqlSpec {

  sealed trait Outcome {
    def roundedFloats: Outcome = this match {
      case Outcome.Rows(schema, rows) => Outcome.Rows(schema, rows.map(roundDecimals).sorted)
      case e: Outcome.Error           => e
    }
  }
  object Outcome {
    final case class Rows(schema: String, rows: Seq[String]) extends Outcome
    final case class Error(key: String) extends Outcome
  }

  final case class Execution(outcome: Outcome, multiStageJobs: Long, guardEvents: Seq[String], executedCommand: Boolean)

  sealed abstract class Verdict(override val toString: String)
  object Verdict {
    case object Command extends Verdict("command")
    case object Equal extends Verdict("equal")
    case object Float extends Verdict("float")
    case object Nondeterministic extends Verdict("nondeterministic")
    case object Mismatch extends Verdict("mismatch")
  }

  final case class QueryResult(
      sql: String, verdict: Verdict, stock: Option[Outcome], nano: Option[Outcome],
      stockMs: Long, nanoMs: Long, multiStageJobs: Long = 0, guardEvents: Seq[String] = Nil) {
    def describe: String = {
      def show(o: Option[Outcome]) = o match {
        case Some(Outcome.Rows(schema, rows)) => s"$schema\n    " + rows.take(20).mkString("\n    ") + (if (rows.size > 20) s"\n    ... ${rows.size} rows" else "")
        case Some(Outcome.Error(key)) => s"ERROR $key"
        case None => "-"
      }
      s"$sql\n  [$verdict, multi-stage jobs in nano: $multiStageJobs]\n  stock: ${show(stock)}\n  nano: ${show(nano)}" +
        guardEvents.map(g => s"\n  guard: $g").mkString
    }
  }

  final case class FileResult(file: String, queries: Seq[QueryResult], tookMs: Long, guardEvents: Long)

  /**
   * Results that legitimately depend on partitioning, row order or time. Matched against the SQL
   * text only after a difference was found.
   */
  val Nondeterministic =
    ("(?is)\\b(rand|randn|random|uniform|randstr|uuid|shuffle|now|current_timestamp|current_date|current_time|" +
      "localtimestamp|monotonically_increasing_id|spark_partition_id|input_file_name|collect_list|collect_set|" +
      "array_agg|first|last|first_value|last_value|any_value|listagg|string_agg|max_by|min_by|mode|" +
      "percentile_approx|approx_percentile|histogram_numeric|tablesample|limit|offset|hll_\\w+|theta_\\w+|kll_\\w+)\\b").r

  private val DecimalNumber = "-?\\d+\\.\\d+(?:[eE][-+]?\\d+)?".r

  private def roundDecimals(line: String): String =
    DecimalNumber.replaceAllIn(line, m =>
      scala.util.matching.Regex.quoteReplacement(
        BigDecimal(m.matched).round(new java.math.MathContext(9)).bigDecimal.stripTrailingZeros.toPlainString))

  /** Error identity: error class (condition) when there is one, else the exception class. */
  def errorKey(e: Throwable): String = e match {
    case t: SparkThrowable if org.apache.spark.sql.sparky.SparkSessionCompat.errorCondition(t) != null =>
      s"${e.getClass.getName}/${org.apache.spark.sql.sparky.SparkSessionCompat.errorCondition(t)}"
    case a: AnalysisException => a.getClass.getName
    case s: SparkException if s.getCause != null => errorKey(s.getCause)
    case other => other.getClass.getName
  }

  /** `SQLQueryTestHelper.isSemanticallySorted` of Spark 4.2.0. */
  def isSemanticallySorted(plan: LogicalPlan): Boolean = plan match {
    case _: Join | _: Aggregate | _: Generate | _: Sample | _: Distinct => false
    case _: DescribeCommandBase | _: DescribeColumnCommand | _: DescribeRelation | _: DescribeColumn => true
    case PhysicalOperation(_, _, s: Sort) if s.global => true
    case _ => plan.children.iterator.exists(isSemanticallySorted)
  }
}
