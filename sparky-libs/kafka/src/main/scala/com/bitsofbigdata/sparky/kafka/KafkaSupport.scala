package com.bitsofbigdata.sparky.kafka

import com.bitsofbigdata.sparky.{ComponentSupport, ConfGroup, ProfileLevel, SparkyComponents}
import com.bitsofbigdata.sparky.kafka.spark.SparkyKafkaSparkExtensions

/** [[SparkyComponents.KAFKA]]: registered through ServiceLoader. */
class KafkaSupport extends ComponentSupport {

  override def component: SparkyComponents = SparkyComponents.KAFKA

  override def groups(level: ProfileLevel): Seq[ConfGroup] =
    KafkaConfGroups.forLevel(patchedEngine = level.includes(ProfileLevel.PATCHED_ENGINE))

  override def claimsDefaultCatalog: Boolean = false

  override def isRuntimeAvailable: Boolean = SparkyKafkaSparkExtensions.connectorPresent

  override def checkClasspath(): Unit =
    if (!isRuntimeAvailable) {
      throw new IllegalStateException(
        "sparky: KAFKA needs org.apache.spark:spark-sql-kafka-0-10 on the classpath (sparky-kafka declares it Provided)")
    }
}
