package com.bitsofbigdata.sparky.testkit

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicLong

/**
 * Fresh, never reused locations for tables and checkpoints. A path that is never reused needs no
 * clean-up between tests and cannot see an earlier test's Delta log or checkpoint state.
 *
 * Paths are on the JVM's storage ([[TestStorage]]): under one local directory per JVM by default
 * (deleted when the JVM exits unless `-Dsparky.keepTestDirs=true`), or `s3a://` with
 * `-Dsparky.storage=s3` (the session then needs [[TestStorage.sparkSettings]]; [[SparkyTestSession]]
 * adds them).
 */
/**
 * Scoped path factory for one test (injected into `@SparkyTest` methods or passed via
 * `withSparkyTest`): prefixes generated paths and table names with the test's scope while keeping
 * every location globally unique across the JVM.
 */
@com.bitsofbigdata.sparky.Experimental
final class SparkyPaths private[testkit] (prefix: String, root: Option[String] = None) {
  private def cleanPrefix: String = prefix.replaceAll("[^a-zA-Z0-9_-]", "_").take(32)

  /** A fresh location named after `name` (not created). */
  def newPath(name: String): String = {
    require(name.matches("[a-zA-Z0-9_.-]+"), "Expected a path component")
    val leaf = if (prefix.isEmpty) name else s"$cleanPrefix-$name"
    root.fold(TestPaths.newPath(leaf))(base => s"$base/$leaf-${TestPaths.nextId()}")
  }

  def newPath(): String = newPath("t")

  /** A fresh local directory (created), whatever the storage. */
  def newLocalDir(name: String): Path =
    if (prefix.isEmpty) TestPaths.newLocalDir(name) else TestPaths.newLocalDir(s"$cleanPrefix-$name")

  /** A fresh catalog-safe table name. */
  def newTableName(prefix: String): String = {
    val safe = if (this.prefix.isEmpty) prefix else s"${this.prefix.replaceAll("[^a-zA-Z0-9_]", "_").take(24)}_$prefix"
    TestPaths.newTableName(safe)
  }

  def newTableName(): String = newTableName("t")
}

@com.bitsofbigdata.sparky.Experimental
object TestPaths {

  private val counter = new AtomicLong()
  private[testkit] def nextId(): Long = counter.incrementAndGet()

  /** Creates a scoped [[SparkyPaths]] instance (useful when passing per-test path factories). */
  def scoped(prefix: String = ""): SparkyPaths = new SparkyPaths(prefix)

  private[testkit] def keepTestDirs: Boolean =
    sys.props.get("sparky.keepTestDirs").orElse(sys.env.get("SPARKY_KEEP_TEST_DIRS")).exists(_.equalsIgnoreCase("true"))

  /** This JVM's local root directory for test data. */
  lazy val localRoot: Path = {
    val dir = Files.createTempDirectory("sparky-tests-")
    if (!keepTestDirs)
      Runtime.getRuntime.addShutdownHook(new Thread(() => deleteRecursively(dir)))
    dir
  }

  private lazy val base: String = if (TestStorage.isS3) TestStorage.newBase("sparky-tests") else localRoot.toString

  /** A fresh location named after `name` (not created). */
  def newPath(name: String): String = s"$base/$name-${counter.incrementAndGet()}"

  def newPath(): String = newPath("t")

  /** A fresh local directory (created), whatever the storage: files a test writes or reads itself. */
  def newLocalDir(name: String): Path = Files.createDirectories(localRoot.resolve(s"$name-${counter.incrementAndGet()}"))

  /** A fresh catalog-safe table name. */
  def newTableName(prefix: String): String = s"${prefix}_${counter.incrementAndGet()}"

  def newTableName(): String = newTableName("t")

  private[testkit] def deleteRecursively(p: Path): Unit =
    if (Files.exists(p)) {
      val s = Files.walk(p)
      try s.sorted(java.util.Comparator.reverseOrder()).forEach(f => Files.deleteIfExists(f))
      finally s.close()
    }
}
