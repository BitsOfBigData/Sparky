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
object TestPaths {

  private val counter = new AtomicLong()

  /** This JVM's local root directory for test data. */
  lazy val localRoot: Path = {
    val dir = Files.createTempDirectory("sparky-tests-")
    if (!sys.props.get("sparky.keepTestDirs").contains("true"))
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
