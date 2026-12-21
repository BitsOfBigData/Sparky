package com.bitsofbigdata.sparky.testkit

import java.util.concurrent.{ExecutionException, TimeUnit}
import scala.collection.mutable
import com.bitsofbigdata.sparky.KafkaBroker
import com.bitsofbigdata.sparky.internal.JavaCompat._
import org.apache.kafka.clients.admin.{Admin, NewTopic}
import org.apache.kafka.common.errors.{GroupIdNotFoundException, UnknownTopicOrPartitionException}

/** Separate class keeps kafka-clients optional for Spark-only tests. */
private[testkit] final class TestKafkaServer(val broker: KafkaBroker) extends AutoCloseable {
  val admin: Admin = broker.createAdmin()
  def close(): Unit = try admin.close() finally broker.close()
}

/** Topic creation returns the real name. All other operations use names literally. */
@com.bitsofbigdata.sparky.Experimental
final class ScopedKafka private[testkit] (scope: SparkyTestScope, server: TestKafkaServer, exclusive: Boolean) {
  private val topics = mutable.Set.empty[String]
  private val groups = mutable.Set.empty[String]
  private val admin = server.admin
  private def broker: KafkaBroker = { scope.checkOpen(); server.broker }
  def bootstrapServers: String = broker.bootstrapServers
  def createTopic(label: String): String = createTopic(label, 1)
  def createTopic(label: String, partitions: Int): String =
    createTopics(java.util.Collections.singletonList(label), partitions).get(0)

  def createTopics(labels: java.util.List[String], partitions: Int): java.util.List[String] = synchronized {
    scope.checkOpen()
    val names = labels.asScala.map(label => if (exclusive) label else scope.name(label)).toVector
    require(names.nonEmpty && names.distinct.size == names.size && partitions > 0, "Expected distinct topics and positive partitions")
    val results = admin.createTopics(names.map(n => new NewTopic(n, partitions, 1.toShort)).asJava).values()
    var failure: Throwable = null
    names.foreach { n =>
      try {
        results.get(n).get(30, TimeUnit.SECONDS)
        topics += n
      } catch {
        case e: Exception => if (failure == null) failure = e else failure.addSuppressed(e)
      }
    }
    if (failure != null) throw failure
    names.asJava
  }
  def registerTopic(topic: String): Unit = synchronized {
    scope.checkOpen()
    require(topic.startsWith(scope.id + "_"), "Expected a topic in this test's namespace")
    topics += topic
  }
  def newConsumerGroupId(label: String): String = synchronized {
    scope.checkOpen()
    val group = scope.name(label) + "_" + java.util.UUID.randomUUID()
    groups += group
    group
  }

  def send(topic: String, value: String): Unit = { broker.send(topic, value); () }
  def send(topic: String, key: String, value: String): Unit = { broker.send(topic, key, value); () }
  def send(topic: String, key: String, value: String, timestamp: Long): Unit = {
    broker.send(topic, key, value, timestamp); ()
  }
  def readStrings(topic: String): java.util.List[String] = broker.readStrings(topic)
  def createAdmin(): Admin = scope.manage(broker.createAdmin())
  def createProducer(): org.apache.kafka.clients.producer.Producer[Array[Byte], Array[Byte]] =
    scope.manage(broker.createProducer())
  def createConsumer(group: String): org.apache.kafka.clients.consumer.Consumer[Array[Byte], Array[Byte]] =
    scope.manage(broker.createConsumer(group))

  private[testkit] def cleanup(policy: Cleanup, reset: Boolean): Unit = synchronized {
    if (reset) {
      groups ++= admin.listConsumerGroups().all().get(15, TimeUnit.SECONDS).asScala.map(_.groupId())
      topics ++= server.broker.topics().asScala
    }
    if ((reset || policy.deleteConsumerGroups) && groups.nonEmpty) {
      val deleted = admin.deleteConsumerGroups(groups.asJava)
      groups.foreach { g =>
        try deleted.deletedGroups().get(g).get(15, TimeUnit.SECONDS)
        catch { case e: ExecutionException if e.getCause.isInstanceOf[GroupIdNotFoundException] => () }
      }
    }
    if ((reset || policy.deleteTopics) && topics.nonEmpty) {
      val deleted = admin.deleteTopics(topics.asJava)
      topics.foreach { t =>
        try deleted.topicNameValues().get(t).get(15, TimeUnit.SECONDS)
        catch { case e: ExecutionException if e.getCause.isInstanceOf[UnknownTopicOrPartitionException] => () }
      }
    }
  }
}
