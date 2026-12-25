package com.bitsofbigdata.sparky.verify.bench

import java.io.File
import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

import com.bitsofbigdata.sparky.internal.JavaCompat._
import scala.sys.process._

/**
 * Runs every (profile, preset) pair in its own JVM (one SparkContext per JVM, cold start per run)
 * and prints/saves a markdown comparison.
 *
 * Args: --scenarios enrich-merge,window-agg  --presets xs,s,m
 *       --profiles ladder|ablation|experimental|additive|all|name,name  --iterations 10  --trace false
 *       --out target/bench
 */
object BenchRunner {

  def main(args: Array[String]): Unit = {
    val opts = args.grouped(2).collect { case Array(k, v) => k.stripPrefix("--") -> v }.toMap
    val scenarios = opts.getOrElse("scenarios", Scenarios.all.map(_.name).mkString(",")).split(',').toSeq.map(Scenarios.byName)
    val presets = opts.getOrElse("presets", "xs,s,m").split(',').toSeq.map(Preset.byName)
    val baseline = Profiles.ladder.filter(p => p.name == "stock" || p.name == "patchedEngine")
    val profiles = opts.getOrElse("profiles", "ladder") match {
      case "ladder"       => Profiles.ladder
      case "ablation"     => baseline ++ Profiles.ablation
      case "experimental" => baseline ++ Profiles.experimental
      case "additive"     => baseline ++ Profiles.additive
      case "all"          => Profiles.all
      case names          => names.split(',').toSeq.map(Profiles.byName)
    }
    def profilesFor(s: ScenarioKind) = profiles.filter(_.appliesTo(s))
    val iterations = opts.getOrElse("iterations", "10")
    val trace = opts.getOrElse("trace", "false")
    val outDir = Paths.get(opts.getOrElse("out", "target/bench"))

    val results = for {
      scenario <- scenarios
      preset <- presets
      profile <- profilesFor(scenario)
    } yield {
      System.err.println(s"[bench] scenario=${scenario.name} preset=${preset.name} profile=${profile.name} ...")
      if (profile.trainingRun) {
        System.err.println(s"[bench]   training run (not measured)")
        runWorker(profile, scenario, preset.name, "2", "false")
      }
      runWorker(profile, scenario, preset.name, iterations, trace)
    }

    val report = render(results, scenarios, profilesFor, presets, iterations)
    println(report)
    Files.createDirectories(outDir)
    val file = outDir.resolve(s"results-${LocalDateTime.now.format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"))}.md")
    Files.write(file, report.getBytes(StandardCharsets.UTF_8))
    System.err.println(s"[bench] report written to $file")
    if (results.exists(_.getOrElse("verified", "false") != "true")) sys.exit(2)
  }

  private def runWorker(p: BenchProfile, scenario: ScenarioKind, preset: String, iterations: String, trace: String): Map[String, String] = {
    val profile = p.name
    val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    // The worker inherits this JVM's options (add-opens, -Xmx) and classpath.
    val jvmOpts = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala.toSeq
      .filterNot(o => o.startsWith("-agentlib") || o.startsWith("-javaagent"))
    Files.createDirectories(Paths.get("target/bench"))
    val cmd = Seq(java) ++ jvmOpts ++ p.jvmOptions.map(_.replace("{scenario}", scenario.name)) ++
      Seq("-cp", System.getProperty("java.class.path"), "com.bitsofbigdata.sparky.verify.bench.BenchWorker",
        "--scenario", scenario.name, "--profile", profile, "--preset", preset, "--iterations", iterations, "--trace", trace)
    val out = new StringBuilder
    val exit = Process(cmd, new File(".")).!(ProcessLogger(line => out.append(line).append('\n'), line => System.err.println(s"  | $line")))
    val result = out.toString.linesIterator.find(_.startsWith("BENCH_RESULT ")).map(parse)
      .getOrElse(Map("scenario" -> scenario.name, "profile" -> profile, "preset" -> preset, "verified" -> s"failed(exit=$exit)"))
    System.err.println(s"[bench]   -> ${result.filter { case (k, _) => k != "checksum" }.map { case (k, v) => s"$k=$v" }.mkString(" ")}")
    result
  }

  private def parse(line: String): Map[String, String] =
    line.stripPrefix("BENCH_RESULT ").split('\t').toSeq.map { kv =>
      val i = kv.indexOf('='); kv.substring(0, i) -> kv.substring(i + 1)
    }.toMap

  private def render(
      results: Seq[Map[String, String]],
      scenarios: Seq[ScenarioKind],
      profilesFor: ScenarioKind => Seq[BenchProfile],
      presets: Seq[Preset],
      iterations: String): String = {
    val sb = new StringBuilder
    val jvm = s"${System.getProperty("java.vm.name")} ${System.getProperty("java.version")}"
    sb.append(s"# sparky benchmark\n\n")
    sb.append(s"1 cold + $iterations warm batches per JVM (fresh JVM per scenario/preset/profile).\n")
    sb.append(s"JVM: $jvm, cores: ${Runtime.getRuntime.availableProcessors}, time zone: ${java.util.TimeZone.getDefault.getID}\n\n")
    sb.append("Profiles:\n\n")
    scenarios.flatMap(profilesFor).distinct.foreach(p =>
      sb.append(s"- `${p.name}`: ${p.description}${if (p.jvmOptions.nonEmpty) p.jvmOptions.mkString(" (JVM: ", " ", ")") else ""}\n"))
    for (scenario <- scenarios) {
      sb.append(s"\n# scenario `${scenario.name}`\n\n${scenario.pipeline}\n")
      presets.foreach { preset =>
        val rows = results.filter(r => r.get("scenario").contains(scenario.name) && r.get("preset").contains(preset.name))
        val stock = rows.find(_.get("profile").contains("stock"))
        val stockWarm = stock.flatMap(_.get("warmMedianMs")).map(_.toDouble)
        val stockCold = stock.flatMap(_.get("coldMs")).map(_.toDouble)
        sb.append(s"\n## `${scenario.name}`, preset `${preset.name}` (${scenario.sizes(preset)})\n\n")
        sb.append("| profile | boot ms | setup ms | cold batch ms | warm median ms | warm p90 ms | speedup warm | speedup cold | jobs/batch | stages/batch | tasks/batch | codegen compiles | verified |\n")
        sb.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|\n")
        rows.foreach { r =>
          def g(k: String) = r.getOrElse(k, "-")
          def speed(base: Option[Double], k: String) =
            (base, r.get(k).map(_.toDouble)) match { case (Some(b), Some(v)) if v > 0 => f"${b / v}%.1fx" case _ => "-" }
          sb.append(s"| `${g("profile")}` | ${g("bootMs")} | ${g("setupMs")} | ${g("coldMs")} | ${g("warmMedianMs")} | ${g("warmP90Ms")} | " +
            s"${speed(stockWarm, "warmMedianMs")} | ${speed(stockCold, "coldMs")} | ${g("jobs")} | ${g("stages")} | ${g("tasks")} | ${g("codegenCompiles")} | ${g("verified")} |\n")
        }
        val sums = rows.flatMap(_.get("checksum")).distinct
        sb.append(s"\nResult checksums identical across profiles: ${if (sums.size == 1) "yes" else s"NO (${sums.mkString(", ")})"}\n")
      }
    }
    sb.toString
  }
}
