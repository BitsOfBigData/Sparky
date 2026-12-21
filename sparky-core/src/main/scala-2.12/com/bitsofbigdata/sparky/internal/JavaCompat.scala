package com.bitsofbigdata.sparky.internal

@com.bitsofbigdata.sparky.InternalApi
object JavaCompat
  extends scala.collection.convert.DecorateAsJava
    with scala.collection.convert.DecorateAsScala {

  def toScalaSeq[A](list: java.util.List[A]): scala.collection.immutable.Seq[A] =
    list.asScala.toVector

  def toScalaPairs[K, V](map: java.util.Map[K, V]): scala.collection.immutable.Seq[(K, V)] =
    map.asScala.toVector
}
