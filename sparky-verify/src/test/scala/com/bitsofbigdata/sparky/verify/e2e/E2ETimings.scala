package com.bitsofbigdata.sparky.verify.e2e

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths, StandardOpenOption}

import com.bitsofbigdata.sparky.internal.JavaCompat._

/** Phase timings of e2e runs: one JSON line per (run, phase) in `<report dir>/e2e/<profile>-<storage>.jsonl`. */
object E2ETimings {

  def dir: Path = Paths.get(sys.props.getOrElse("sparky.report", "target/reports"), "e2e")

  private var started = Set.empty[String]

  def record(engine: String, storage: String, run: Int, phases: Seq[(String, Long)]): Unit = synchronized {
    Files.createDirectories(dir)
    val file = dir.resolve(s"$engine-$storage.jsonl")
    val key = file.toString
    val mode =
      if (started(key)) Seq(StandardOpenOption.APPEND)
      else { started += key; Seq(StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.CREATE) }
    val lines = phases.map { case (phase, ms) =>
      s"""{"engine":"$engine","storage":"$storage","run":$run,"phase":"$phase","ms":$ms}"""
    }
    Files.write(file, lines.asJava, StandardCharsets.UTF_8, (mode :+ StandardOpenOption.WRITE): _*)
  }
}

/**
 * Merges the timing files of all profiles/storages into `report.md`: per phase the cold run (run 1)
 * and the median of the warm runs. Run the e2e tests with `SPARKY_PROFILES=stock,...` to compare
 * against stock Spark, then
 * `sbt "sparkyVerify/Test/runMain com.bitsofbigdata.sparky.verify.e2e.E2EReport"`
 */
object E2EReport {

  private final case class Entry(engine: String, storage: String, run: Int, phase: String, ms: Long)

  private val Line = """\{"engine":"([^"]+)","storage":"([^"]+)","run":(\d+),"phase":"([^"]+)","ms":(\d+)\}""".r

  def main(args: Array[String]): Unit = {
    val dir = E2ETimings.dir
    val entries = Files.list(dir).iterator().asScala.filter(_.toString.endsWith(".jsonl")).toSeq
      .flatMap(f => Files.readAllLines(f).asScala)
      .collect { case Line(e, s, r, p, ms) => Entry(e, s, r.toInt, p, ms.toLong) }
    val report = render(entries)
    Files.write(dir.resolve("report.md"), report.getBytes(StandardCharsets.UTF_8))
    println(report)
  }

  private def median(xs: Seq[Long]): Long = if (xs.isEmpty) 0 else xs.sorted.apply(xs.size / 2)

  private val order = Seq("stock", "singleNodeConfig", "planRewrites", "patchedEngine")

  private def render(entries: Seq[Entry]): String = {
    val sb = new StringBuilder("# e2e: IoT pipeline per profile\n\nCold = run 1, warm = median of the other runs (ms).\n")
    entries.map(_.storage).distinct.sorted.foreach { storage =>
      val es = entries.filter(_.storage == storage)
      val phases = es.map(_.phase).distinct
      val engines = es.map(_.engine).distinct.sortBy(e => (order.indexOf(e) match { case -1 => 99; case i => i }, e))
      def cold(engine: String, phase: String) = es.filter(e => e.engine == engine && e.phase == phase && e.run == 1).map(_.ms).sum
      def warm(engine: String, phase: String) = median(es.filter(e => e.engine == engine && e.phase == phase && e.run > 1).map(_.ms))
      sb.append(s"\n## storage: $storage\n\n")
      sb.append(engines.flatMap(e => Seq(s"$e cold", s"$e warm")).mkString("| phase | ", " | ", " |\n"))
      sb.append(("|---" +: engines.flatMap(_ => Seq("|---:", "|---:"))).mkString("", "", "|\n"))
      phases.foreach { p =>
        sb.append(engines.flatMap(e => Seq(cold(e, p), warm(e, p))).mkString(s"| $p | ", " | ", " |\n"))
      }
      sb.append(engines.flatMap(e => Seq(phases.map(cold(e, _)).sum, phases.map(warm(e, _)).sum))
        .mkString("| **pipeline total** | ", " | ", " |\n"))
    }
    sb.toString
  }
}
