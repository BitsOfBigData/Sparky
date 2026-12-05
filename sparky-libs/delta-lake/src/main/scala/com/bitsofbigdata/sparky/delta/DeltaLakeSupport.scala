package com.bitsofbigdata.sparky.delta

import com.bitsofbigdata.sparky.{ComponentSupport, ConfGroup, ProfileLevel, SparkyComponents}

/** [[SparkyComponents.DELTA_LAKE]]: registered through ServiceLoader. */
class DeltaLakeSupport extends ComponentSupport {

  override def component: SparkyComponents = SparkyComponents.DELTA_LAKE

  override def groups(level: ProfileLevel): Seq[ConfGroup] =
    DeltaConfGroups.forLevel(patchedEngine = level.includes(ProfileLevel.PATCHED_ENGINE))

  override def checkClasspath(): Unit =
    try Class.forName(DeltaConfGroups.DeltaExtension, false, getClass.getClassLoader)
    catch {
      case _: ClassNotFoundException =>
        throw new IllegalStateException(
          "sparky: DELTA_LAKE needs io.delta:delta-spark on the classpath (sparky-delta-lake declares it Provided)")
    }
}
