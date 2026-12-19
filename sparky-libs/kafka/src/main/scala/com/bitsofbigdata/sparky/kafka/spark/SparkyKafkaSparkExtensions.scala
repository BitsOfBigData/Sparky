package com.bitsofbigdata.sparky.kafka.spark

import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule

/**
 * Registered explicitly by `SparkySession.builder()` (via `KafkaSupport.registerExtensions`) on
 * every profile including `stock`: puts `format("kafka")` on the in-memory broker when
 * `kafka.bootstrap.servers` names one (`InMemoryKafkaRule`). Inert for real addresses, and absent
 * when Spark's Kafka connector (`spark-sql-kafka-0-10`) is not on the classpath.
 */
class SparkyKafkaSparkExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit =
    if (SparkyKafkaSparkExtensions.connectorPresent) extensions.injectPostHocResolutionRule(_ => SparkyKafkaSparkExtensions.rule)
}

object SparkyKafkaSparkExtensions {

  private def loader: ClassLoader =
    Option(Thread.currentThread().getContextClassLoader).getOrElse(getClass.getClassLoader)

  lazy val connectorPresent: Boolean =
    try { Class.forName("org.apache.spark.sql.kafka010.KafkaSourceProvider", false, loader); true }
    catch { case _: ClassNotFoundException | _: NoClassDefFoundError => false }

  /** By name, so this class loads without the connector. */
  lazy val rule: Rule[LogicalPlan] =
    Class.forName("org.apache.spark.sql.kafka010.sparky.InMemoryKafkaRule$", true, loader)
      .getField("MODULE$").get(null).asInstanceOf[Rule[LogicalPlan]]
}
