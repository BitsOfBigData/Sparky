ThisBuild / organization := "com.bitsofbigdata.sparky"
ThisBuild / scalaVersion := "2.13.18"
ThisBuild / version      := "0.1.0-SNAPSHOT"

// Sparky comes from the sources of this repository (sbt loads ../.. as a second build; the main
// build does not know about examples). SPARKY=published uses the artifacts in ~/.m2 instead
// (`sbt publishM2` in the repository root), as a project outside the repository would.
lazy val sparkyFromSources = !sys.env.get("SPARKY").contains("published")
lazy val sparkyDeltaLakeSources = ProjectRef(file("../.."), "sparkyDeltaLake")
lazy val sparkyTestkitSources   = ProjectRef(file("../.."), "sparkyTestkit")
lazy val sparkyKafkaSources     = ProjectRef(file("../.."), "sparkyKafka")

ThisBuild / resolvers += Resolver.mavenLocal

lazy val sparkVersion          = "4.2.0"
lazy val deltaVersion          = "4.4.1"
lazy val sparkyVersion         = "0.2.0-SNAPSHOT"
lazy val testcontainersVersion = "2.0.5"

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

/**
 * Two sets of tests in `src/test/scala`, told apart by package, so that one set can be run on its
 * own (sbt aliases below; in IntelliJ, "Run" on the package):
 *  - `com.bitsofbigdata.sparky.iothub.plain`: adopting Sparky in an existing project
 *    (sparky-delta-lake, sparky-kafka; no testkit);
 *  - `com.bitsofbigdata.sparky.iothub.sparkytestkit`: the same tests on sparky-testkit's helpers.
 * One `Test` configuration with all Sparky modules as plain test dependencies. Each set runs in a
 * forked JVM of its own (`testGrouping`): the JVM has one SparkContext, and the sets pick their
 * profiles differently (plain: SparkySession defaults or original Spark; testkit: `-Dsparky.profile`, from
 * `SPARKY_PROFILE`, default planRewrites).
 */
lazy val PlainPackage   = "com.bitsofbigdata.sparky.iothub.plain"
lazy val TestkitPackage = "com.bitsofbigdata.sparky.iothub.sparkytestkit"

// SPARKY_PROFILE=stock|singleNodeConfig|planRewrites|patchedEngine (testkit set; default planRewrites)
lazy val testkitJavaOptions: Seq[String] = sys.env.get("SPARKY_PROFILE").map(p => s"-Dsparky.profile=$p").toSeq

// The two JVMs one after the other: run side by side, the sparkytestkit set fails with
// ClassNotFoundException of the job's classes in Spark tasks (and both would take -Xmx6g at once).
Global / concurrentRestrictions += Tags.limit(Tags.ForkedTestGroup, 1)

addCommandAlias("testPlain", s"testOnly $PlainPackage.*")
addCommandAlias("testTestkit", s"testOnly $TestkitPackage.*")

lazy val testDependencies = Seq(
  "org.scalatest"     %% "scalatest"            % "3.2.20",
  "org.testcontainers" % "testcontainers"       % testcontainersVersion,
  "org.testcontainers" % "testcontainers-kafka" % testcontainersVersion
)

/**
 * Tests run concurrently by default: suites in parallel in the forked JVM, and the tests of a suite
 * in parallel (`ParallelTestExecution` in the suites). `IOT_HUB_PARALLEL=false` runs one at a time.
 */
lazy val parallelTests = !sys.env.get("IOT_HUB_PARALLEL").contains("false")

lazy val forkedTestSettings = Seq(
  fork               := true,
  javaOptions       ++= sparkJvmOptions ++ (if (parallelTests) Seq("-Xmx" + sys.env.getOrElse("SPARKY_TEST_HEAP", "6g")) else Nil),
  javaHome           := sparkJavaHome,
  parallelExecution  := parallelTests,
  testForkedParallel := parallelTests
)

lazy val root = (project in file("."))
  // What adopting Sparky needs (sparky-delta-lake, sparky-kafka for the error producer), and the
  // testkit for the sparkytestkit set (the plain set does not use it).
  .dependsOn((if (sparkyFromSources)
    Seq[ClasspathDep[ProjectReference]](
      sparkyDeltaLakeSources % Test, sparkyKafkaSources % Test, sparkyTestkitSources % Test)
    else Nil): _*)
  .settings(
    name := "iot-hub",
    scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-Xlint", "-release:17"),
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql"            % sparkVersion,
      "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,
      "io.delta"         %% "delta-spark_4.2"      % deltaVersion
    ) ++ testDependencies.map(_ % Test) ++
      (if (sparkyFromSources) Nil else Seq(
        "com.bitsofbigdata" %% "sparky-delta-lake-spark_4.2" % sparkyVersion % Test,
        "com.bitsofbigdata" %% "sparky-kafka-spark_4.2"      % sparkyVersion % Test,
        "com.bitsofbigdata" %% "sparky-testkit-spark_4.2"    % sparkyVersion % Test)),
    Compile / mainClass := Some("com.bitsofbigdata.sparky.iothub.Main"),
    run / fork          := true,
    run / javaOptions  ++= sparkJvmOptions,
    run / javaHome      := sparkJavaHome,
    run / connectInput  := false,
    inConfig(Test)(forkedTestSettings ++ Seq(
      // One forked JVM per set, each with Test / javaOptions plus its own options.
      testGrouping := {
        val forkOpts = forkOptions.value // javaHome, javaOptions, working directory, env of Test
        def group(name: String, tests: Seq[TestDefinition], extraOptions: Seq[String]) =
          Tests.Group(name, tests, Tests.SubProcess(forkOpts.withRunJVMOptions(forkOpts.runJVMOptions ++ extraOptions)))
        val (testkit, plain) = definedTests.value.partition(_.name.startsWith(TestkitPackage + "."))
        Seq(group("plain", plain, Nil), group("sparkytestkit", testkit, testkitJavaOptions)).filter(_.tests.nonEmpty)
      }
    ))
  )

// Same 120 cases as testPlain. The full testTestkit run also includes DeltaCommitsSpec.
addCommandAlias("testMatched", "testOnly " + Seq("Delivery", "ErrorTopic", "Ingestion", "LateReading",
  "Meter", "Pipeline", "Reading").map(name => s"$TestkitPackage.${name}Spec").mkString(" "))
