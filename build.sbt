ThisBuild / organization := "com.bitsofbigdata"
// Releases set SPARKY_VERSION (CI, from the release branch release/<version>).
ThisBuild / version      := sys.env.getOrElse("SPARKY_VERSION", "0.2.0-SNAPSHOT")
// Jar-only classpaths: class-data-sharing (AppCDS) archives cannot include classes from directories.
ThisBuild / exportJars   := true

lazy val scala213 = "2.13.18"
lazy val scala212 = "2.12.20"

// Select target Spark minor line via SPARK_LINE or -Dspark.line (default: 4.2).
lazy val sparkLine: String =
  sys.props.get("spark.line").orElse(sys.env.get("SPARK_LINE")).getOrElse("4.2")

lazy val sparkVersion: String = sparkLine match {
  case "4.2" => "4.2.0"
  case "4.1" => "4.1.4"
  case "4.0" => "4.0.5"
  case "3.5" => "3.5.10"
  case other => sys.error(s"Unsupported SPARK_LINE='$other'. Supported lines: 3.5, 4.0, 4.1, 4.2.")
}
lazy val deltaArtifact: String = sparkLine match {
  case "3.5" => "delta-spark"
  case other => s"delta-spark_$other"
}
lazy val deltaVersion: String = sparkLine match {
  case "3.5" => "3.3.3"
  case _     => "4.4.1"
}
lazy val icebergVersion: String = sparkLine match {
  // Apache Iceberg's Spark 4.2 runtime ships in 1.13.0 (published on Apache Snapshots).
  case "4.2" => "1.13.0-SNAPSHOT"
  case _     => "1.12.0"
}
lazy val hadoopVersion: String = sparkLine match {
  case "4.2" => "3.5.0"
  case "4.1" => "3.4.2"
  case "4.0" => "3.4.1"
  case "3.5" => "3.3.4"
}
lazy val kafkaVersion: String = sparkLine match {
  case "4.2" => "3.9.2"
  case "4.1" => "3.9.1"
  case "4.0" => "3.9.1"
  case "3.5" => "3.4.1"
}
lazy val crossScalaForLine: Seq[String] = sparkLine match {
  case "3.5" => Seq(scala213, scala212)
  case _     => Seq(scala213)
}
lazy val sparkExtraSourceDirs: Seq[String] = sparkLine match {
  case "4.2" => Seq("scala-spark-4", "scala-spark-4.1-plus", "scala-spark-4.2")
  case "4.1" => Seq("scala-spark-4", "scala-spark-4.1-plus", "scala-spark-pre-4.2", "scala-spark-4.1")
  case "4.0" => Seq("scala-spark-4", "scala-spark-pre-4.1", "scala-spark-pre-4.2", "scala-spark-4.0")
  case "3.5" => Seq("scala-spark-3", "scala-spark-pre-4.1", "scala-spark-pre-4.2", "scala-spark-3.5")
}
lazy val needsApacheSnapshots: Boolean = icebergVersion.endsWith("-SNAPSHOT")

ThisBuild / scalaVersion := scala213

lazy val scalaTestVersion      = "3.2.20"
lazy val testcontainersVersion = "2.0.5"
lazy val junitVersion          = "6.1.3"

ThisBuild / resolvers ++= (
  if (needsApacheSnapshots)
    Seq("Apache Snapshots" at "https://repository.apache.org/content/repositories/snapshots")
  else Nil
)

lazy val sparkSql            = "org.apache.spark"   %% "spark-sql" % sparkVersion
lazy val delta               = "io.delta"           %% deltaArtifact % deltaVersion
lazy val iceberg             = "org.apache.iceberg" %% s"iceberg-spark-runtime-$sparkLine" % icebergVersion
lazy val hadoopAws           = "org.apache.hadoop"  %  "hadoop-aws" % hadoopVersion
lazy val testcontainers      = "org.testcontainers" %  "testcontainers" % testcontainersVersion
lazy val testcontainersKafka = "org.testcontainers" %  "testcontainers-kafka" % testcontainersVersion
lazy val junitApi            = "org.junit.jupiter"  %  "junit-jupiter-api" % junitVersion
lazy val kafkaClients        = "org.apache.kafka"   %  "kafka-clients" % kafkaVersion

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

// Forked test groups run one at a time: parallel JVMs would distort timings.
Global / concurrentRestrictions += Tags.limit(Tags.ForkedTestGroup, 1)

lazy val commonSettings = Seq(
  crossScalaVersions := crossScalaForLine,
  target             := baseDirectory.value / "target" / s"spark-$sparkLine",
  Compile / unmanagedSourceDirectories ++= sparkExtraSourceDirs.map((Compile / sourceDirectory).value / _),
  Test / unmanagedSourceDirectories ++= sparkExtraSourceDirs.map((Test / sourceDirectory).value / _),
  scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-Xlint", "-release:17"),
  javacOptions ++= Seq("--release", "17", "-proc:none"),
  libraryDependencies += "org.scalatest" %% "scalatest" % scalaTestVersion % Test,
  Test / fork              := true,
  Test / javaOptions      ++= sparkJvmOptions,
  Test / javaHome          := sparkJavaHome,
  Test / parallelExecution := false,
  run / fork               := true,
  run / javaOptions       ++= sparkJvmOptions,
  run / javaHome           := sparkJavaHome,
  run / connectInput       := false
)

// Maven Central: group com.bitsofbigdata, artifactId <module>-spark_<x.y>_<scala>,
// signed (sbt-pgp, key passphrase from PGP_PASSPHRASE), staged locally and released with sbt's
// built-in Central Portal support (sonaRelease; credentials from SONATYPE_USERNAME/SONATYPE_PASSWORD).
ThisBuild / homepage := Some(url("https://sparky.bitsofbigdata.com"))
ThisBuild / description := "Fast Apache Spark, Delta Lake and Iceberg for tests"
ThisBuild / pomIncludeRepository := { _ => false }
ThisBuild / licenses := Seq("FSL-1.1-ALv2" -> url("https://fsl.software/FSL-1.1-ALv2.template.md"))
ThisBuild / developers := List(
  Developer("kwojcik", "Kamil Wójcik", "kwojcik@bitsofbigdata.com", url("https://bitsofbigdata.com")))
ThisBuild / scmInfo := Some(ScmInfo(
  url("https://github.com/BitsOfBigData/sparky"), "scm:git:https://github.com/BitsOfBigData/sparky.git"))
ThisBuild / publishTo := {
  if (isSnapshot.value) Some("central-snapshots" at "https://central.sonatype.com/repository/maven-snapshots/")
  else localStaging.value
}
Global / pgpPassphrase := sys.env.get("PGP_PASSPHRASE").map(_.toCharArray)

/** The published modules: the Spark line in the artifactId (sbt adds the Scala suffix). */
lazy val publishedModule = Seq(
  moduleName := s"${name.value}-spark_$sparkLine"
)

/** Runs the named suites each in a JVM of their own, all others together in one more JVM. */
def isolatedSuites(names: String*) = Test / testGrouping := {
  val tests = (Test / definedTests).value
  val fork  = (Test / forkOptions).value.withRunJVMOptions((Test / javaOptions).value.toVector)
  val (isolated, shared) = tests.partition(t => names.exists(n => t.name == n || t.name.endsWith("." + n)))
  (Tests.Group("shared", shared, Tests.SubProcess(fork)) +:
    isolated.map(t => Tests.Group(t.name, Seq(t), Tests.SubProcess(fork)))).filter(_.tests.nonEmpty)
}

// API (SparkySession, SparkyProfiles, SparkyExtensions), profiles, plan rules, inline engine,
// ServiceLoader activation. kafka-clients only for the KafkaBroker interface (implemented by sparky-kafka).
lazy val sparkyCore = (project in file("sparky-core"))
  .settings(
    commonSettings,
    publishedModule,
    name := "sparky-core",
    libraryDependencies ++= Seq(sparkSql % Provided, kafkaClients % Provided),
    // Plain-session and rule-executor tests need their own fresh JVMs (no SparkContext yet).
    isolatedSuites("InertExtensionsSpec", "FastRuleExecSpec")
  )

// Component DELTA_LAKE.
lazy val sparkyDeltaLake = (project in file("sparky-libs/delta-lake"))
  .dependsOn(sparkyCore)
  .settings(
    commonSettings,
    publishedModule,
    name := "sparky-delta-lake",
    libraryDependencies ++= Seq(sparkSql % Provided, delta % Provided),
    isolatedSuites("DeltaBugfixesSpec", "DeltaTableCacheSpec", "DriverTxnWriteSpec")
  )

// Component ICEBERG.
lazy val sparkyIceberg = (project in file("sparky-libs/iceberg"))
  .dependsOn(sparkyCore)
  .settings(
    commonSettings,
    publishedModule,
    name := "sparky-iceberg",
    libraryDependencies ++= Seq(sparkSql % Provided, iceberg % Provided),
    isolatedSuites("IcebergOptimizationsSpec")
  )

// Real Kafka connector tuning and native Docker broker helpers.
// The clients need no Spark; everything is the consumer's (Provided).
lazy val sparkyKafka = (project in file("sparky-libs/kafka"))
  .dependsOn(sparkyCore)
  .settings(
    commonSettings,
    publishedModule,
    name := "sparky-kafka",
    libraryDependencies ++= Seq(
      sparkSql % Provided,
      kafkaClients % Provided,
      "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion % Provided,
      testcontainers % Provided,
      testcontainersKafka % Provided
    )
  )

// Test helpers for consumers, each usable on its own in any test framework: DataFrame and job
// assertions, Isolation, TestPaths, Delta/streaming helpers, an optional shared session, local or S3
// storage. Java/JUnit 5/6 statics and an opt-in isolation extension in src/main/java (testkit.junit).
// Spark, Delta, hadoop-aws, testcontainers and JUnit are the consumer's (Provided); Delta and S3 are
// optional at runtime. No dependency on a test framework (JUnit only for testkit.junit).
lazy val sparkyTestkit = (project in file("sparky-testkit"))
  .dependsOn(sparkyCore, sparkyDeltaLake % Test, sparkyIceberg % Test, sparkyKafka % Test)
  .settings(
    commonSettings,
    publishedModule,
    name := "sparky-testkit",
    isolatedSuites("SparkyTestContextSpec"),
    libraryDependencies ++= Seq(
      sparkSql % Provided,
      delta % Provided,
      kafkaClients % Provided,
      hadoopAws % Provided,
      testcontainers % Provided,
      testcontainersKafka % Test,
      junitApi % Provided,
      "com.github.sbt.junit" % "jupiter-interface" % JupiterKeys.jupiterVersion.value % Test
    ),
    Test / javaOptions += s"-Dsparky.storage=${sys.env.getOrElse("SPARKY_STORAGE", "local")}"
  )

// Convenience aggregator bundle: pulls all Sparky modules (core, delta-lake, iceberg, kafka, testkit)
// with one dependency. Published as an empty JAR (no classes of its own) so Maven/Gradle/sbt
// deduplicate transitive dependencies cleanly and Maven users need no `<type>pom</type>`.
lazy val sparkyAll = (project in file("sparky-all"))
  .dependsOn(sparkyCore, sparkyDeltaLake, sparkyIceberg, sparkyKafka, sparkyTestkit)
  .settings(
    commonSettings,
    publishedModule,
    name := "sparky-all",
    libraryDependencies ++= Seq(
      sparkSql % Test,
      delta % Test,
      iceberg % Test,
      kafkaClients % Test,
      "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion % Test
    ),
    isolatedSuites("AutoDetectSpec")
  )


lazy val root = (project in file("."))
  .aggregate(sparkyCore, sparkyDeltaLake, sparkyIceberg, sparkyKafka, sparkyTestkit, sparkyAll)
  .settings(
    name := "sparky",
    publish / skip := true,
    crossScalaVersions := Nil
  )
