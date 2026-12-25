package com.bitsofbigdata.sparky.kafka

import com.bitsofbigdata.sparky.ConfGroup

/**
 * Real-broker Kafka tuning groups of [[com.bitsofbigdata.sparky.SparkyComponents.KAFKA]].
 *
 * Tune Spark reads and writes against a Kafka broker:
 *
 *  - [[semanticsPreserving]] (every non-stock profile): disables background cache evictor threads and
 *    injects fast test-oriented defaults (`fetch.max.wait.ms=10`, `retry.backoff.ms=10`, `linger.ms=0`)
 *    whenever not explicitly set by the user. Offsets are retried 60 times every 50 ms instead of 3 times
 *    every 1000 ms (the same total wait) if the user set neither `fetchOffset.numRetries` nor
 *    `fetchOffset.retryIntervalMs`.
 *  - [[patchedEngineOnly]] (`patchedEngine`): pools real driver `AdminClient` and executor
 *    `KafkaConsumer` instances across queries/tests (eliminating per-query connection churn) and
 *    sets lean producer defaults (`acks=1`, `enable.idempotence=false`).
 */
@com.bitsofbigdata.sparky.Experimental
object KafkaConfGroups {

  /** Inject fast client/connector defaults into real `format("kafka")` sources and sinks. */
  val FastOptionsEnabled   = com.bitsofbigdata.sparky.SparkyOptions.KAFKA_FAST_OPTIONS_ENABLED
  /** Pool real driver `AdminClient` and executor `KafkaConsumer` instances across queries. */
  val PooledClientsEnabled = com.bitsofbigdata.sparky.SparkyOptions.KAFKA_POOLED_CLIENTS_ENABLED
  /** Set lean single-broker producer defaults (`acks=1`, `enable.idempotence=false`) when unset. */
  val LeanProducerEnabled  = com.bitsofbigdata.sparky.SparkyOptions.KAFKA_LEAN_PRODUCER_ENABLED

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
