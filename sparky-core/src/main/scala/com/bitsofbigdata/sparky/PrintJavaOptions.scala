package com.bitsofbigdata.sparky

/**
 * Prints a profile as test JVM options, ready to paste into a build, for code that creates its own
 * session with `SparkSession.builder().getOrCreate()`:
 *
 * `--profile singleNodeConfig|planRewrites` (default `planRewrites`), `--components DELTA_LAKE`,
 * `--format sbt|gradle|maven|plain` (default `sbt`).
 */
object PrintJavaOptions {
  def main(args: Array[String]): Unit = {
    def arg(name: String, default: String) =
      args.sliding(2).collectFirst { case Array(`name`, v) => v }.getOrElse(default)
    val profile = SparkyProfiles.fromName(arg("--profile", "planRewrites"), arg("--components", ""))
    require(!profile.needsInlineContext, "patchedEngine needs SparkySession.builder(); JVM options cannot activate it")
    val opts = profile.javaOptions
    val text = arg("--format", "sbt") match {
      case "sbt"    => opts.map(o => s"""  "$o"""").mkString("Test / javaOptions ++= Seq(\n", ",\n", "\n)")
      case "gradle" => opts.map(o => s"""    jvmArgs '$o'""").mkString("tasks.withType(Test).configureEach {\n", "\n", "\n}")
      case "maven"  => opts.mkString("<argLine>", " ", "</argLine>")
      case "plain"  => opts.mkString("\n")
      case other    => throw new IllegalArgumentException(s"unknown format '$other' (sbt, gradle, maven, plain)")
    }
    println(text)
  }
}
