ThisBuild / organization := "com.bitsofbigdata.sparky"
ThisBuild / scalaVersion := "2.13.18"
ThisBuild / version      := "0.1.0-SNAPSHOT"

// Sparky comes from the sources of this repository (sbt loads ../.. as a second build; the main
// build does not know about examples). SPARKY=published uses the artifacts in ~/.m2 instead
// (`sbt publishM2` in the repository root), as a project outside the repository would.
lazy val sparkyFromSources     = !sys.env.get("SPARKY").contains("published")
lazy val sparkyIcebergSources  = ProjectRef(file("../.."), "sparkyIceberg")
lazy val sparkyKafkaSources    = ProjectRef(file("../.."), "sparkyKafka")
lazy val sparkyTestkitSources  = ProjectRef(file("../.."), "sparkyTestkit")

ThisBuild / resolvers += Resolver.mavenLocal
// Apache Iceberg's Spark 4.2 runtime ships in 1.13.0 (currently on Apache Snapshots).
ThisBuild / resolvers += "Apache Snapshots" at "https://repository.apache.org/content/repositories/snapshots"

lazy val sparkVersion   = "4.2.0"
lazy val icebergVersion = "1.13.0-SNAPSHOT"
lazy val sparkyVersion  = "0.3.0-SNAPSHOT"

// Spark needs these opens on JDK 17+.
lazy val sparkJvmOptions: Seq[String] = Seq("-Xmx" + sys.env.getOrElse("SPARKY_TEST_HEAP", "2g")) ++
  Seq(
    "java.lang", "java.lang.invoke", "java.lang.reflect", "java.io", "java.net", "java.nio",
    "java.util", "java.util.concurrent", "java.util.concurrent.atomic", "jdk.internal.ref",
    "sun.nio.ch", "sun.nio.cs", "sun.security.action", "sun.util.calendar"
  ).map(p => s"--add-opens=java.base/$p=ALL-UNNAMED") :+
  "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED"

// Forked JVMs run on JDK 21 (SPARK_JAVA_HOME overrides); the system default JDK may be newer.
lazy val sparkJavaHome: Option[File] =
  sys.env.get("SPARK_JAVA_HOME").map(file)
    .orElse(Some(file(sys.props("user.home")) / ".local/opt/jdk21").filter(_.exists()))

// SPARKY_PROFILE=stock|singleNodeConfig|planRewrites|patchedEngine (default: patchedEngine)
// SPARKY_ICEBERG_TUNING=false runs standard sparky-core without sparky-iceberg optimizations (for A/B comparison)
lazy val profileOptions: Seq[String] =
  sys.env.get("SPARKY_PROFILE").map(p => s"-Dsparky.profile=$p").toSeq ++
    sys.env.get("SPARKY_ICEBERG_TUNING").map(v => s"-Dorderlakehouse.icebergTuning=$v").toSeq

// Tests run concurrently by default; ORDER_LAKEHOUSE_PARALLEL=false runs sequentially.
lazy val parallelTests = !sys.env.get("ORDER_LAKEHOUSE_PARALLEL").contains("false")

lazy val root = (project in file("."))
  .dependsOn((if (sparkyFromSources)
    Seq[ClasspathDep[ProjectReference]](
      sparkyIcebergSources % Test, sparkyKafkaSources % Test, sparkyTestkitSources % Test)
    else Nil): _*)
  .settings(
    name := "order-lakehouse",
    scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-Xlint", "-release:17"),
    libraryDependencies ++= Seq(
      "org.apache.spark"   %% "spark-sql"                  % sparkVersion,
      "org.apache.spark"   %% "spark-sql-kafka-0-10"       % sparkVersion,
      "org.apache.iceberg" %% "iceberg-spark-runtime-4.2"  % icebergVersion,
      "org.testcontainers" % "testcontainers-kafka" % "2.0.5" % Test,
      "org.scalatest"      %% "scalatest"                  % "3.2.20" % Test
    ) ++ (if (sparkyFromSources) Nil else Seq(
      "com.bitsofbigdata" %% "sparky-iceberg-spark_4.2" % sparkyVersion % Test,
      "com.bitsofbigdata" %% "sparky-kafka-spark_4.2"   % sparkyVersion % Test,
      "com.bitsofbigdata" %% "sparky-testkit-spark_4.2" % sparkyVersion % Test
    )),
    Compile / mainClass := Some("com.bitsofbigdata.sparky.orderlakehouse.Main"),
    run / fork          := true,
    run / javaOptions  ++= sparkJvmOptions,
    run / javaHome      := sparkJavaHome,
    run / connectInput  := false,
    Test / fork               := true,
    Test / javaOptions       ++= sparkJvmOptions ++ (if (parallelTests) Seq("-Xmx" + sys.env.getOrElse("SPARKY_TEST_HEAP", "4g")) else Nil) ++ profileOptions,
    Test / javaHome           := sparkJavaHome,
    Test / parallelExecution  := parallelTests,
    Test / testForkedParallel := parallelTests
  )
