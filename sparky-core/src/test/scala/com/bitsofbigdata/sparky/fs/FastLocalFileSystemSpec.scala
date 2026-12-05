package com.bitsofbigdata.sparky.fs

import java.io.FileNotFoundException
import java.nio.file.{Files, Path => NioPath}

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileContext, FileStatus, FileSystem, Options, Path, RawLocalFileSystem}
import org.apache.hadoop.fs.permission.FsPermission
import org.scalatest.funsuite.AnyFunSuite

/** The fork-free local file system gives the same results as Hadoop's own. */
class FastLocalFileSystemSpec extends AnyFunSuite {

  private val conf = new Configuration()
  private val hadoop = { val fs = new RawLocalFileSystem; fs.initialize(java.net.URI.create("file:///"), conf); fs }
  private val nano = { val fs = new FastRawLocalFileSystem; fs.initialize(java.net.URI.create("file:///"), conf); fs }
  private val dir: NioPath = Files.createTempDirectory("nano-fs")

  private def p(name: String) = new Path(dir.resolve(name).toUri)

  private def comparable(s: FileStatus) =
    (s.getPath, s.isDirectory, s.isFile, s.isSymlink, if (s.isSymlink) s.getSymlink else null, s.getLen)

  test("getFileLinkStatus matches Hadoop for files, directories, links, dangling links and missing paths") {
    Files.write(dir.resolve("file"), "abc".getBytes)
    Files.createDirectory(dir.resolve("sub"))
    Files.createSymbolicLink(dir.resolve("link"), dir.resolve("file"))
    Files.createSymbolicLink(dir.resolve("relative-link"), java.nio.file.Paths.get("file"))
    Files.createSymbolicLink(dir.resolve("dangling"), dir.resolve("nowhere"))
    // both path forms: qualified (file:/...) and plain (/...), Hadoop treats them differently
    for (n <- Seq("file", "sub", "link", "relative-link", "dangling"); path <- Seq(p(n), new Path(dir.resolve(n).toString))) {
      def outcome(fs: RawLocalFileSystem) = scala.util.Try(comparable(fs.getFileLinkStatus(path))).toEither.left.map(_.getClass)
      assert(outcome(nano) == outcome(hadoop), path)
    }
    assert(hadoop.getFileLinkStatus(new Path(dir.resolve("link").toString)).isSymlink, "plain paths do see links")
    intercept[FileNotFoundException](hadoop.getFileLinkStatus(p("missing")))
    intercept[FileNotFoundException](nano.getFileLinkStatus(p("missing")))
  }

  test("setPermission and create set the same POSIX modes as Hadoop") {
    Seq("644", "600", "755", "700", "640").foreach { mode =>
      val octal = new FsPermission(Integer.parseInt(mode, 8).toShort)
      Seq("h" -> hadoop, "m" -> nano).foreach { case (n, fs) =>
        val f = p(s"perm-$n-$mode")
        fs.create(f).close()
        fs.setPermission(f, octal)
      }
      assert(Files.getPosixFilePermissions(dir.resolve(s"perm-m-$mode")) == Files.getPosixFilePermissions(dir.resolve(s"perm-h-$mode")), mode)
    }
    Seq("h" -> hadoop, "m" -> nano).foreach { case (n, fs) => fs.create(p(s"created-$n")).close() }
    assert(Files.getPosixFilePermissions(dir.resolve("created-m")) == Files.getPosixFilePermissions(dir.resolve("created-h")))
  }

  test("FileContext rename through FastLocalFs keeps Hadoop's no-overwrite semantics") {
    val c = new Configuration()
    c.set("fs.AbstractFileSystem.file.impl", classOf[FastLocalFs].getName)
    c.set("fs.file.impl", classOf[FastLocalFileSystem].getName)
    c.setBoolean("fs.file.impl.disable.cache", true)
    val fc = FileContext.getFileContext(c)
    val (a, b) = (p("fc-a"), p("fc-b"))
    fc.create(a, java.util.EnumSet.of(org.apache.hadoop.fs.CreateFlag.CREATE)).close()
    fc.create(b, java.util.EnumSet.of(org.apache.hadoop.fs.CreateFlag.CREATE)).close()
    intercept[org.apache.hadoop.fs.FileAlreadyExistsException](fc.rename(a, b, Options.Rename.NONE))
    fc.rename(a, b, Options.Rename.OVERWRITE)
    assert(!Files.exists(dir.resolve("fc-a")) && Files.exists(dir.resolve("fc-b")))
    assert(FileSystem.get(java.net.URI.create("file:///"), c).isInstanceOf[FastLocalFileSystem])
  }
}
