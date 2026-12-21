package com.bitsofbigdata.sparky.kafka.spark

import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule

/** Install the tuning rule only when the Kafka connector is available. */
@com.bitsofbigdata.sparky.InternalApi
class SparkyKafkaSparkExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit =
    if (SparkyKafkaSparkExtensions.connectorPresent) extensions.injectPostHocResolutionRule(_ => SparkyKafkaSparkExtensions.rule)
}

@com.bitsofbigdata.sparky.InternalApi
object SparkyKafkaSparkExtensions {

  private def loader: ClassLoader =
    Option(Thread.currentThread().getContextClassLoader).getOrElse(getClass.getClassLoader)

  lazy val connectorPresent: Boolean =
    try { Class.forName("org.apache.spark.sql.kafka010.KafkaSourceProvider", false, loader); true }
    catch { case _: ClassNotFoundException | _: NoClassDefFoundError => false }

  /** By name, so this class loads without the connector. */
  lazy val rule: Rule[LogicalPlan] =
    Class.forName("org.apache.spark.sql.kafka010.sparky.RealKafkaRule$", true, loader)
      .getField("MODULE$").get(null).asInstanceOf[Rule[LogicalPlan]]
}
