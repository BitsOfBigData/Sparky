package com.bitsofbigdata.sparky.kafka

import java.util.concurrent.ConcurrentHashMap

import com.bitsofbigdata.sparky.internal.JavaCompat._

import org.apache.kafka.common.config.ConfigException

/**
 * The JVM's open in-memory brokers by address (`sparkykafka://host:9092`, lower case). Clients created from
 * settings find their broker here by `bootstrap.servers`, so code that has only the settings,
 * such as a function Spark runs on an executor, reaches the right broker.
 */
private[kafka] object Brokers {

  private val byAddress = new ConcurrentHashMap[String, InMemoryBroker]()

  private def normalize(address: String): String = address.trim.toLowerCase(java.util.Locale.ROOT)

  def register(broker: InMemoryBroker): Unit = byAddress.put(normalize(broker.bootstrapServers), broker)

  def unregister(broker: InMemoryBroker): Unit = byAddress.remove(normalize(broker.bootstrapServers), broker)

  /** A new broker with a fresh address `sparkykafka://kafka-<8 hex digits>:9092`. */
  def newBroker(settings: BrokerSettings): InMemoryBroker = {
    def fresh(): InMemoryBroker = {
      val host = s"kafka-${java.util.UUID.randomUUID().toString.take(8)}"
      val broker = new InMemoryBroker(host, settings)
      if (byAddress.putIfAbsent(normalize(broker.bootstrapServers), broker) == null) broker else fresh()
    }
    fresh()
  }

  def addressIn(configs: Map[String, AnyRef]): Option[String] =
    configs.get("bootstrap.servers").collect {
      case s: String               => s
      case l: java.util.List[_]    => l.asScala.mkString(",")
    }.map(_.trim).filter(_.nonEmpty)

  /**
   * The broker at `bootstrapServers`. A list (`a:9092,b:9092`) must name one broker, as all
   * entries of a real list belong to one cluster.
   */
  def resolve(bootstrapServers: String): InMemoryBroker = {
    val found = bootstrapServers.split(',').map(_.trim).filter(_.nonEmpty).map(a => a -> Option(byAddress.get(normalize(a))))
    found.collectFirst { case (a, None) => a }.foreach(a => throw unknown(a))
    found.flatMap(_._2).distinct match {
      case Array(one) => one
      case Array()    => throw new ConfigException(s"sparky-kafka: bootstrap.servers is empty")
      case several    => throw new ConfigException(
        s"sparky-kafka: bootstrap.servers=$bootstrapServers names several in-memory brokers (${several.map(_.bootstrapServers).mkString(", ")})")
    }
  }

  private def unknown(address: String): ConfigException = {
    val open = byAddress.keySet.asScala.toSeq.sorted
    val hint =
      if (InMemoryBroker.isInMemory(address)) " It may have been closed, or the address is mistyped."
      else s" It is not an in-memory address (${InMemoryBroker.Scheme}...): the settings still point at real Kafka."
    new ConfigException(s"sparky-kafka: no in-memory Kafka broker at '$address'.$hint " +
      "Create one with SparkyExtensions.InMemoryKafka.newBroker() and use its bootstrapServers. " +
      s"Open brokers: ${open.mkString(", ")}")
  }
}
