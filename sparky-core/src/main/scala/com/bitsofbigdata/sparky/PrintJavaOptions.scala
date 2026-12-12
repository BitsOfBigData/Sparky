package com.bitsofbigdata.sparky

/**
 * Prints a profile as test JVM options, ready to paste into a build, for code that creates its own
 * session with `SparkSession.builder().getOrCreate()`:
 *
 * `--profile singleNodeConfig|planRewrites` (default `planRewrites`), `--components DELTA_LAKE`,
 * `--format sbt|gradle|maven|plain` (default `sbt`).
 */
object PrintJavaOptions {
  private val Usage =
    "Usage: PrintJavaOptions [--profile singleNodeConfig|planRewrites] [--components DELTA_LAKE] [--format sbt|gradle|maven|plain]"

  def main(args: Array[String]): Unit = {
    if (args.contains("--help") || args.contains("-h")) {
      println(Usage)
      return
    }
    var profileName = "planRewrites"
    var components = ""
    var format = "sbt"
    var i = 0
    while (i < args.length) {
      def nextValue(flag: String): String = {
        if (i + 1 >= args.length) throw new IllegalArgumentException(s"missing value for $flag\n$Usage")
        i += 2
        args(i - 1)
      }
      args(i) match {
        case "--profile"    => profileName = nextValue("--profile")
        case "--components" => components = nextValue("--components")
        case "--format"     => format = nextValue("--format")
        case other          => throw new IllegalArgumentException(s"unknown option '$other'\n$Usage")
      }
    }
    val profile = SparkyProfiles.fromName(profileName, components)
    require(!profile.needsInlineContext, "patchedEngine needs SparkySession.builder(); JVM options cannot activate it")
    val opts = profile.javaOptions
    val text = format match {
      case "sbt"    => opts.map(o => s"""  "$o"""").mkString("Test / javaOptions ++= Seq(\n", ",\n", "\n)")
      case "gradle" => opts.map(o => s"""    jvmArgs '$o'""").mkString("tasks.withType(Test).configureEach {\n", "\n", "\n}")
      case "maven"  => opts.mkString("<argLine>", " ", "</argLine>")
      case "plain"  => opts.mkString("\n")
      case other    => throw new IllegalArgumentException(s"unknown format '$other' (sbt, gradle, maven, plain)")
    }
    println(text)
  }
}
