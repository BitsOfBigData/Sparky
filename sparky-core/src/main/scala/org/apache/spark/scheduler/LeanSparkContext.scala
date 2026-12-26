package org.apache.spark.scheduler

import scala.reflect.ClassTag

import com.bitsofbigdata.sparky.SparkyOptions
import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.broadcast.{Broadcast, ByReferenceBroadcast}
import org.apache.spark.util.SerializableConfiguration

/**
 * Skips work of `SparkContext` that only remote executors need. In Spark's package to reach `clean`
 * and `broadcastInternal`, which are the same in every supported Spark version.
 */
@com.bitsofbigdata.sparky.InternalApi
abstract class LeanSparkContext(config: SparkConf) extends SparkContext(config) {

  // `false` while the constructor of SparkContext runs, which is Spark's own behaviour.
  private val confByReference = config.getBoolean(SparkyOptions.CONF_BROADCAST_BY_REFERENCE, defaultValue = true)
  private val trustSpark      = config.getBoolean(SparkyOptions.TRUST_SPARK_CLOSURES, defaultValue = true)

  /** Whether jobs started from the current thread run inline. */
  protected def inlineEnabled: Boolean

  /**
   * While jobs run inline, closures are not checked for serializability here. The check serializes every
   * RDD closure with the plan it references, and inline tasks leave per-task state in driver-side operators
   * (e.g. `SortExec.rowSorter`), so it would fail on plans that already ran. Jobs with user functions are
   * serialized when they run. Spark's own lambdas are not analyzed either: there is nothing to clean in them.
   */
  override private[spark] def clean[F <: AnyRef](f: F, checkSerializable: Boolean = true): F =
    if (!inlineEnabled) super.clean(f, checkSerializable)
    else if (trustSpark && isSparkLambda(f)) f
    else super.clean(f, checkSerializable = false)

  /** A lambda compiled into Spark, or into Delta's and Sparky's classes in Spark's packages. */
  private def isSparkLambda(f: AnyRef): Boolean = {
    val c = f.getClass
    c.isSynthetic && c.getName.startsWith("org.apache.spark.") && c.getName.contains("$$Lambda")
  }

  /**
   * Every file scan broadcasts its Hadoop configuration, and Spark serializes its about 1,000 entries
   * into blocks for remote executors. In local mode tasks read the original object anyway, so it is
   * kept by reference. All other values are Spark's business, and fail as usual if not serializable.
   */
  override private[spark] def broadcastInternal[T: ClassTag](value: T, serializedOnly: Boolean): Broadcast[T] =
    if (confByReference && isLocal && !isStopped && value.isInstanceOf[SerializableConfiguration])
      new ByReferenceBroadcast[T](value)
    else super.broadcastInternal(value, serializedOnly)
}
