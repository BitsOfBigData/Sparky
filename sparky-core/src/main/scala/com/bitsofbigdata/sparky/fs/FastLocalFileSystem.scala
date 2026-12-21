package com.bitsofbigdata.sparky.fs

import java.io.FileNotFoundException
import java.net.URI
import java.nio.file.{Files, Path => NioPath, Paths}
import java.nio.file.attribute.PosixFilePermissions

import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{ChecksumFs, DelegateToFileSystem, FileStatus, FsConstants, FsServerDefaults, FSLinkResolver, LocalFileSystem, Path, RawLocalFileSystem}
import org.apache.hadoop.fs.local.LocalConfigKeys
import org.apache.hadoop.fs.permission.FsPermission

/**
 * Hadoop's `RawLocalFileSystem` without forked processes. Without the native libhadoop library,
 * Hadoop runs `chmod` in a shell for every file it creates and `readlink` (twice) for every
 * `FileContext.rename`, which Spark's streaming checkpoints and Delta's `HDFSLogStore` use for
 * every commit: ~130 process launches per streaming micro-batch in a test.
 *
 * Same results through `java.nio`: permissions are set to the same POSIX mode, link status is
 * computed exactly like Hadoop's own (`deprecatedGetFileLinkStatusInternal`, including its quirk
 * of not seeing links behind qualified paths) with the link target read by
 * `Files.readSymbolicLink` instead of `readlink`. Everything else, including `rename`
 * (and with it commit atomicity), is Hadoop's implementation.
 */
@com.bitsofbigdata.sparky.InternalApi
class FastRawLocalFileSystem extends RawLocalFileSystem {

  override def setPermission(p: Path, permission: FsPermission): Unit =
    if (permission.getStickyBit) super.setPermission(p, permission) // not expressible with PosixFilePermission
    else
      try Files.setPosixFilePermissions(nio(p), PosixFilePermissions.fromString(permission.toString.take(9)))
      catch { case _: UnsupportedOperationException => super.setPermission(p, permission) }

  override def getFileLinkStatus(f: Path): FileStatus = {
    val target = readLink(f)
    val status =
      try {
        val fs = getFileStatus(f)
        if (target.isEmpty) fs
        else new FileStatus(fs.getLen, false, fs.getReplication, fs.getBlockSize, fs.getModificationTime,
          fs.getAccessTime, fs.getPermission, fs.getOwner, fs.getGroup, new Path(target), f)
      } catch {
        // dangling link (File.exists is false for it), or a race with a delete of the link
        case _: FileNotFoundException if target.nonEmpty =>
          new FileStatus(0, false, 0, 0, 0, 0, FsPermission.getDefault, "", "", new Path(target), f)
      }
    if (status.isSymlink) status.setSymlink(FSLinkResolver.qualifySymlinkTarget(getUri, status.getPath, status.getSymlink))
    status
  }

  private def nio(p: Path): NioPath = pathToFile(p).toPath

  /**
   * `FileUtil.readLink(new File(f.toString))` without the `readlink` process. Like Hadoop, it looks
   * at `f.toString` as a file name: for a qualified path (`file:/...`) that name does not exist, so
   * no link is reported, exactly as with Hadoop's own implementation.
   */
  private def readLink(f: Path): String =
    try {
      val file = Paths.get(f.toString)
      if (Files.isSymbolicLink(file)) Files.readSymbolicLink(file).toString else ""
    } catch {
      case NonFatal(_) => ""
    }
}

/** `fs.file.impl`: Hadoop's checksummed `LocalFileSystem` over [[FastRawLocalFileSystem]]. */
@com.bitsofbigdata.sparky.InternalApi
class FastLocalFileSystem extends LocalFileSystem(new FastRawLocalFileSystem)

/** `fs.AbstractFileSystem.file.impl` (FileContext API): Hadoop's `LocalFs` over [[FastRawLocalFileSystem]]. */
@com.bitsofbigdata.sparky.InternalApi
class FastLocalFs(uri: URI, conf: Configuration) extends ChecksumFs(new FastRawLocalFs(uri, conf)) {
  def this(conf: Configuration) = this(FsConstants.LOCAL_FS_URI, conf)
}

/** Hadoop's `RawLocalFs` (package-private constructors) over [[FastRawLocalFileSystem]]. */
@com.bitsofbigdata.sparky.InternalApi
class FastRawLocalFs(uri: URI, conf: Configuration)
    extends DelegateToFileSystem(uri, new FastRawLocalFileSystem, conf, FsConstants.LOCAL_FS_URI.getScheme, false) {
  override def getUriDefaultPort: Int = -1
  override def getServerDefaults(f: Path): FsServerDefaults = LocalConfigKeys.getServerDefaults()
  @deprecated("matches the deprecated Hadoop method it overrides", "")
  override def getServerDefaults(): FsServerDefaults = LocalConfigKeys.getServerDefaults()
  override def isValidName(src: String): Boolean = true
}
