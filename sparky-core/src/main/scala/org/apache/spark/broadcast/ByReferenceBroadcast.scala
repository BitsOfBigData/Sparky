package org.apache.spark.broadcast

import java.util.concurrent.atomic.AtomicLong

import scala.reflect.ClassTag

import com.google.common.cache.{Cache, CacheBuilder}
import org.apache.spark.SparkException

/**
 * A broadcast within one JVM: holds the value itself, no blocks. Tasks that went through the
 * DAGScheduler carry a serialized copy, which resolves to the original on deserialization (the
 * original is alive while the plan or RDD of the running job references it).
 */
private[spark] final class ByReferenceBroadcast[T: ClassTag](@transient private var held: T)
  extends Broadcast[T](ByReferenceBroadcast.nextId.getAndIncrement()) {

  ByReferenceBroadcast.live.put(id, this)

  override protected def getValue(): T = held
  override protected def doUnpersist(blocking: Boolean): Unit = ()
  override protected def doDestroy(blocking: Boolean): Unit = {
    ByReferenceBroadcast.live.invalidate(id)
    held = null.asInstanceOf[T]
  }

  private def readResolve(): AnyRef = {
    val original = ByReferenceBroadcast.live.getIfPresent(id)
    if (original == null) throw new SparkException(s"sparky: broadcast $id is gone (destroyed, or read in another JVM)")
    original
  }
}

private[spark] object ByReferenceBroadcast {
  // Far above the ids Spark's BroadcastManager hands out.
  private val nextId = new AtomicLong(1L << 40)
  private val live: Cache[java.lang.Long, AnyRef] = CacheBuilder.newBuilder().weakValues().build[java.lang.Long, AnyRef]()
}
