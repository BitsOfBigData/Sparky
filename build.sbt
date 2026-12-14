ThisBuild / organization := "com.bitsofbigdata"
ThisBuild / scalaVersion := "2.13.18"
// Releases set SPARKY_VERSION (CI, from the release branch release/<version>/spark_<x.y>).
ThisBuild / version      := sys.env.getOrElse("SPARKY_VERSION", "0.2.0-SNAPSHOT")
// Jar-only classpaths: class-data-sharing (AppCDS) archives cannot include classes from directories.
ThisBuild / exportJars   := true

lazy val sparkVersion          = "4.2.0"
lazy val sparkLine             = sparkVersion.split('.').take(2).mkString(".") // in artifactIds: sparky-core-spark_4.2
lazy val deltaVersion          = "4.4.1"
// Apache Iceberg's Spark 4.2 runtime ships in 1.13.0 (currently published to Apache Snapshots).
lazy val icebergVersion        = "1.13.0-SNAPSHOT"
lazy val scalaTestVersion      = "3.2.20"
lazy val hadoopVersion         = "3.5.0" // Spark 4.2.0's Hadoop
lazy val testcontainersVersion = "2.0.5"
lazy val junitVersion          = "6.1.3"
lazy val kafkaVersion          = "3.9.2" // Spark 4.2.0's kafka-clients

ThisBuild / resolvers += "Apache Snapshots" at "https://repository.apache.org/content/repositories/snapshots"

lazy val sparkSql       = "org.apache.spark"   %% "spark-sql"       % sparkVersion
lazy val delta          = "io.delta"           %% s"delta-spark_$sparkLine" % deltaVersion
lazy val iceberg        = "org.apache.iceberg" %% s"iceberg-spark-runtime-$sparkLine" % icebergVersion
lazy val hadoopAws      = "org.apache.hadoop"  %  "hadoop-aws"      % hadoopVersion
lazy val testcontainers      = "org.testcontainers" %  "testcontainers"       % testcontainersVersion
lazy val testcontainersKafka = "org.testcontainers" %  "testcontainers-kafka" % testcontainersVersion
lazy val junitApi       = "org.junit.jupiter"  %  "junit-jupiter-api" % junitVersion
lazy val kafkaClients   = "org.apache.kafka"   %  "kafka-clients"   % kafkaVersion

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

// Forked test groups run one at a time: parallel JVMs would distort timings.
Global / concurrentRestrictions += Tags.limit(Tags.ForkedTestGroup, 1)

lazy val commonSettings = Seq(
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

// Maven Central: group com.bitsofbigdata, artifactId <module>-spark_<x.y>_2.13,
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
// ServiceLoader activation. kafka-clients only for the SparkyKafka interface (implemented by sparky-kafka).
lazy val sparkyCore = (project in file("sparky-core"))
  .settings(
    commonSettings,
    publishedModule,
    name := "sparky-core",
    libraryDependencies ++= Seq(sparkSql % Provided, kafkaClients % Provided),
    Compile / mainClass := Some("com.bitsofbigdata.sparky.PrintJavaOptions"),
    run / javaOptions := Nil,
    // Activation through JVM options needs a fresh JVM (no SparkContext yet).
    isolatedSuites("AutoActivationSpec", "InertExtensionsSpec", "FastRuleExecSpec")
  )

// Component DELTA_LAKE.
lazy val sparkyDeltaLake = (project in file("sparky-libs/delta-lake"))
  .dependsOn(sparkyCore)
  .settings(
    commonSettings,
    publishedModule,
    name := "sparky-delta-lake",
    libraryDependencies ++= Seq(sparkSql % Provided, delta % Provided),
    isolatedSuites("DeltaBugfixesSpec")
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

// SparkyExtensions.InMemoryKafka: in-memory Kafka (Producer, Consumer, Admin on one in-JVM store),
// plus Spark's format("kafka") on it when kafka.bootstrap.servers names an in-memory broker.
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
    libraryDependencies ++= Seq(
      sparkSql % Provided,
      delta % Provided,
      kafkaClients % Provided,
      hadoopAws % Provided,
      testcontainers % Provided,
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
  .settings(name := "sparky", publish / skip := true)
