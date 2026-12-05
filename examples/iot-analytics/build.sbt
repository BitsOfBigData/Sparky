ThisBuild / organization := "com.bitsofbigdata.sparky"
ThisBuild / scalaVersion := "2.13.18"
ThisBuild / version      := "0.1.0-SNAPSHOT"

// Sparky comes from the sources of this repository (sbt loads ../.. as a second build; the main
// build does not know about examples). SPARKY=published uses the artifacts in ~/.m2 instead
// (`sbt publishM2` in the repository root), as a project outside the repository would.
lazy val sparkyFromSources = !sys.env.get("SPARKY").contains("published")
lazy val sparkyKafkaSources = ProjectRef(file("../.."), "sparkyKafka")

ThisBuild / resolvers += Resolver.mavenLocal

lazy val sparkVersion          = "4.2.0"
lazy val sparkyVersion         = "0.1.0-SNAPSHOT"
lazy val testcontainersVersion = "2.0.5"

// Spark needs these opens on JDK 17+.
lazy val sparkJvmOptions: Seq[String] = Seq("-Xmx2g") ++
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

lazy val root = (project in file("."))
  // Tests: sparky-kafka (in-memory Kafka for Spark's format("kafka") and for clients; brings sparky-core).
  .dependsOn((if (sparkyFromSources) Seq[ClasspathDep[ProjectReference]](sparkyKafkaSources % Test) else Nil): _*)
  .settings(
    name := "iot-analytics",
    scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-Xlint", "-release:17"),
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql"            % sparkVersion,
      "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,
      "org.scalatest"     %% "scalatest"            % "3.2.20"              % Test,
      // only for the "Before Sparky" lines of the tests (Kafka in Docker)
      "org.testcontainers" % "testcontainers-kafka" % testcontainersVersion % Test
    ) ++ (if (sparkyFromSources) Nil else Seq("com.bitsofbigdata" %% "sparky-kafka-spark_4.2" % sparkyVersion % Test)),
    Compile / mainClass := Some("com.bitsofbigdata.sparky.iotanalytics.Main"),
    run / fork          := true,
    run / javaOptions  ++= sparkJvmOptions,
    run / javaHome      := sparkJavaHome,
    run / connectInput  := false,
    Test / fork               := true,
    Test / javaOptions       ++= sparkJvmOptions,
    Test / javaHome           := sparkJavaHome,
    // Suites run at the same time in the test JVM: every test has its own in-memory broker,
    // topics and checkpoint, so concurrent streaming queries share nothing.
    Test / parallelExecution  := true,
    Test / testForkedParallel := true
  )
