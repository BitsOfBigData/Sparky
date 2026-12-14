package com.bitsofbigdata.sparky.kafka

import com.bitsofbigdata.sparky.ConfGroup

/**
 * Real-broker Kafka tuning groups of [[com.bitsofbigdata.sparky.SparkyComponents.KAFKA]].
 *
 * Unlike `SparkyExtensions.InMemoryKafka` (which replaces the broker for `sparkykafka://`
 * addresses), these groups speed up Spark's `format("kafka")` against a **real** Kafka broker
 * (e.g. Testcontainers):
 *
 *  - [[semanticsPreserving]] (every profile): disables background cache evictor threads and
 *    injects fast test-oriented defaults (`fetch.max.wait.ms=10`, `fetchOffset.retryIntervalMs=50`,
 *    `retry.backoff.ms=10`, `linger.ms=0`) whenever not explicitly set by the user.
 *  - [[patchedEngineOnly]] (`patchedEngine`): pools real driver `AdminClient` and executor
 *    `KafkaConsumer` instances across queries/tests (eliminating per-query connection churn) and
 *    sets lean producer defaults (`acks=1`, `enable.idempotence=false`).
 */
object KafkaConfGroups {

  /** Inject fast client/connector defaults into real `format("kafka")` sources and sinks. */
  val FastOptionsEnabled   = "spark.sparky.kafka.fastOptions.enabled"
  /** Pool real driver `AdminClient` and executor `KafkaConsumer` instances across queries. */
  val PooledClientsEnabled = "spark.sparky.kafka.pooledClients.enabled"
  /** Set lean single-broker producer defaults (`acks=1`, `enable.idempotence=false`) when unset. */
  val LeanProducerEnabled  = "spark.sparky.kafka.leanProducer.enabled"

  /** Disable idle pool-evictor daemon threads in short-lived test JVMs. */
  val poolEvictors: ConfGroup = ConfGroup(
    "kafka-pool-evictors",
    Map(
      "spark.kafka.consumer.cache.evictorThreadRunInterval"             -> "0",
      "spark.kafka.consumer.fetchedData.cache.evictorThreadRunInterval" -> "0",
      "spark.kafka.producer.cache.evictorThreadRunInterval"             -> "0"
    ),
    static = true
  )

  /** Semantics-preserving fast poll/retry defaults for real Kafka sources and sinks. */
  val fastOptions: ConfGroup = ConfGroup(
    "kafka-fast-options",
    Map(FastOptionsEnabled -> "true")
  )

  /** `patchedEngine`: pool real `AdminClient` and `KafkaConsumer` connections across queries. */
  val pooledClients: ConfGroup = ConfGroup(
    "kafka-pooled-clients",
    Map(PooledClientsEnabled -> "true")
  )

  /** `patchedEngine`: lean single-broker producer defaults (`acks=1`, `enable.idempotence=false`). */
  val leanProducer: ConfGroup = ConfGroup(
    "kafka-lean-producer",
    Map(LeanProducerEnabled -> "true")
  )

  /** Every profile: semantics-preserving settings. */
  val semanticsPreserving: Seq[ConfGroup] = Seq(poolEvictors, fastOptions)

  /** Profile `patchedEngine` adds these: pooled real clients and lean producer defaults. */
  val patchedEngineOnly: Seq[ConfGroup] = Seq(pooledClients, leanProducer)

  /** The component's groups for a profile level. */
  def forLevel(patchedEngine: Boolean): Seq[ConfGroup] =
    semanticsPreserving ++ (if (patchedEngine) patchedEngineOnly else Nil)

  lazy val known: Seq[ConfGroup] = semanticsPreserving ++ patchedEngineOnly

  def byName(name: String): ConfGroup =
    known.find(_.name == name).getOrElse(
      throw new IllegalArgumentException(s"unknown kafka group '$name' (known: ${known.map(_.name).mkString(", ")})"))
}
