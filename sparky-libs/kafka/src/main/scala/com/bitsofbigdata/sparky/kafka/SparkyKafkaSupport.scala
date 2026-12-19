package com.bitsofbigdata.sparky.kafka

import com.bitsofbigdata.sparky.internal.JavaCompat._

import com.bitsofbigdata.sparky.{KafkaBroker, SparkyKafka}
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.producer.Producer

/**
 * `SparkyExtensions.InMemoryKafka`, registered through `ServiceLoader`. It is the JVM's default
 * broker (`sparkykafka://default:9092`); it creates brokers, and clients created from settings go to the
 * broker named by their `bootstrap.servers`.
 */
final class SparkyKafkaSupport extends InMemoryBroker(SparkyKafkaSupport.DefaultHost, BrokerSettings.Default) with SparkyKafka {

  Brokers.register(this)

  override def newBroker(): KafkaBroker = Brokers.newBroker(BrokerSettings.Default)

  override def newBroker(configs: java.util.Map[String, String]): KafkaBroker =
    Brokers.newBroker(BrokerSettings.parse(configs.asScala.toMap))

  override def newBroker(properties: java.util.Properties): KafkaBroker =
    Brokers.newBroker(BrokerSettings.parse(Settings.of(properties)))

  override def broker(bootstrapServers: String): KafkaBroker = Brokers.resolve(bootstrapServers)

  private def target(configs: java.util.Map[String, AnyRef]): InMemoryBroker =
    Brokers.addressIn(configs.asScala.toMap).map(Brokers.resolve).getOrElse(this)

  override def createProducer[K, V](configs: java.util.Map[String, AnyRef]): Producer[K, V] = target(configs) match {
    case me if me eq this => super.createProducer[K, V](configs)
    case other            => other.createProducer[K, V](configs)
  }

  override def createConsumer[K, V](configs: java.util.Map[String, AnyRef]): Consumer[K, V] = target(configs) match {
    case me if me eq this => super.createConsumer[K, V](configs)
    case other            => other.createConsumer[K, V](configs)
  }

  override def createAdmin(configs: java.util.Map[String, AnyRef]): Admin = target(configs) match {
    case me if me eq this => super.createAdmin(configs)
    case other            => other.createAdmin(configs)
  }

  override def close(): Unit =
    throw new UnsupportedOperationException("sparky-kafka: the default broker cannot be closed; use reset()")
}

object SparkyKafkaSupport {
  val DefaultHost = "default"
}
