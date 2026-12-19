package com.bitsofbigdata.sparky.kafka

import java.lang.reflect.{InvocationHandler, InvocationTargetException, Method, Proxy}

import com.bitsofbigdata.sparky.internal.JavaCompat._

import org.apache.kafka.clients.admin._
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.{IsolationLevel, KafkaFuture, TopicCollection, TopicPartition, TopicPartitionInfo}
import org.apache.kafka.common.errors.{InvalidPartitionsException, OffsetOutOfRangeException, UnknownTopicOrPartitionException}
import org.apache.kafka.common.internals.KafkaFutureImpl

/**
 * `Admin` on the in-memory broker, as a dynamic proxy: topics (`createTopics`, `deleteTopics`,
 * `listTopics`, `describeTopics`), `listOffsets`, `deleteRecords`, `listConsumerGroupOffsets`;
 * every other call fails with `UnsupportedOperationException`. Results are completed futures.
 */
private[kafka] object InMemoryAdmin {

  def apply(broker: InMemoryBroker): Admin =
    Proxy.newProxyInstance(classOf[Admin].getClassLoader, Array(classOf[Admin]), new Handler(broker)).asInstanceOf[Admin]

  private def done[T](v: T): KafkaFuture[T] = KafkaFuture.completedFuture(v)

  private def failed[T](e: Throwable): KafkaFuture[T] = {
    val f = new KafkaFutureImpl[T]
    f.completeExceptionally(e)
    f
  }

  private def attempt[T](body: => T): KafkaFuture[T] = try done(body) catch { case e: Exception => failed(e) }

  private final class Handler(broker: InMemoryBroker) extends InvocationHandler {
    @volatile private var closed = false

    private def ensureOpen(): Unit =
      if (closed) throw new IllegalStateException("This AdminClient has already been closed.")

    override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = {
      def arg[T](i: Int): T = args(i).asInstanceOf[T]
      method.getName match {
        case "toString" if method.getParameterCount == 0 => "InMemoryAdmin(sparky-kafka)"
        case "hashCode" if method.getParameterCount == 0 => Integer.valueOf(System.identityHashCode(proxy))
        case "equals" if method.getParameterCount == 1   => java.lang.Boolean.valueOf(proxy eq args(0))
        case _ if method.isDefault =>
          try InvocationHandler.invokeDefault(proxy, method, args: _*)
          catch { case e: InvocationTargetException => throw e.getCause }
        case "close"                    => closed = true; null
        case "metrics"                  => ensureOpen(); java.util.Collections.emptyMap()
        case "createTopics"             => ensureOpen(); createTopics(arg[java.util.Collection[NewTopic]](0))
        case "deleteTopics"             => ensureOpen(); deleteTopics(arg[TopicCollection](0))
        case "listTopics"               => ensureOpen(); listTopics()
        case "describeTopics"           => ensureOpen(); describeTopics(arg[TopicCollection](0))
        case "listOffsets"              => ensureOpen(); listOffsets(arg[java.util.Map[TopicPartition, OffsetSpec]](0), arg[ListOffsetsOptions](1))
        case "deleteRecords"            => ensureOpen(); deleteRecords(arg[java.util.Map[TopicPartition, RecordsToDelete]](0))
        case "listConsumerGroupOffsets" => ensureOpen(); listGroupOffsets(arg[java.util.Map[String, ListConsumerGroupOffsetsSpec]](0))
        case other => throw new UnsupportedOperationException(
          s"sparky-kafka: Admin.$other is not supported by the in-memory broker")
      }
    }

    private def createTopics(newTopics: java.util.Collection[NewTopic]): CreateTopicsResult = {
      val futures = newTopics.asScala.map { nt =>
        nt.name -> attempt {
          val configs = Option(nt.configs).map(_.asScala.toMap).getOrElse(Map.empty[String, String])
          val partitions = nt.numPartitions()
          val resolved =
            if (partitions == 0) throw new InvalidPartitionsException("Number of partitions must be at least 1, got 0")
            else if (partitions < 0) broker.settings.numPartitions
            else partitions
          val t = broker.newTopic(nt.name, resolved, TopicSettings.parse(configs))
          new CreateTopicsResult.TopicMetadataAndConfig(t.id, t.partitions.size, 1, new Config(java.util.Collections.emptyList()))
        }
      }.toMap
      new CreateTopicsResult(futures.asJava) {}
    }

    private def deleteTopics(topics: TopicCollection): DeleteTopicsResult = topics match {
      case names: TopicCollection.TopicNameCollection =>
        val futures = names.topicNames.asScala.map(n => n -> attempt[Void] {
          if (broker.topic(n).isEmpty) throw new UnknownTopicOrPartitionException(s"Topic $n does not exist")
          broker.deleteTopic(n)
          null
        }).toMap
        new DeleteTopicsResult(null, futures.asJava) {}
      case ids: TopicCollection.TopicIdCollection =>
        val futures = ids.topicIds.asScala.map(id => id -> attempt[Void] {
          val t = broker.topicById(id).getOrElse(throw new UnknownTopicOrPartitionException(s"Topic id $id does not exist"))
          broker.deleteTopic(t.name)
          null
        }).toMap
        new DeleteTopicsResult(futures.asJava, null) {}
      case other => throw new UnsupportedOperationException(s"sparky-kafka: ${other.getClass.getName} is not supported")
    }

    private def listTopics(): ListTopicsResult = broker.synchronized {
      SparkyAdminAccess.listTopicsResult(broker.topicNames.toSeq.sorted
        .map(n => n -> new TopicListing(n, broker.topic(n).get.id, false)).toMap.asJava)
    }

    private def description(t: Topic): TopicDescription =
      new TopicDescription(t.name, false,
        t.partitions.indices.map(p => new TopicPartitionInfo(p, broker.node, java.util.Collections.singletonList(broker.node), java.util.Collections.singletonList(broker.node))).asJava,
        java.util.Collections.emptySet(), t.id)

    private def describeTopics(topics: TopicCollection): DescribeTopicsResult = topics match {
      case names: TopicCollection.TopicNameCollection =>
        val futures = names.topicNames.asScala.map(n => n -> attempt(description(
          broker.topic(n).getOrElse(throw new UnknownTopicOrPartitionException(s"Topic $n does not exist"))))).toMap
        new DescribeTopicsResult(null, futures.asJava) {}
      case ids: TopicCollection.TopicIdCollection =>
        val futures = ids.topicIds.asScala.map(id => id -> attempt(description(
          broker.topicById(id).getOrElse(throw new UnknownTopicOrPartitionException(s"Topic id $id does not exist"))))).toMap
        new DescribeTopicsResult(futures.asJava, null) {}
      case other => throw new UnsupportedOperationException(s"sparky-kafka: ${other.getClass.getName} is not supported")
    }

    private def listOffsets(specs: java.util.Map[TopicPartition, OffsetSpec], options: ListOffsetsOptions): ListOffsetsResult = {
      val isolation = Option(options).map(_.isolationLevel).getOrElse(IsolationLevel.READ_UNCOMMITTED)
      val futures = specs.asScala.map { case (tp, spec) =>
        tp -> attempt(broker.synchronized {
          val log = broker.log(tp)
          val end = log.endFor(isolation)
          def visibleEntries = log.entries.iterator.takeWhile(_.offset < end).filter(_.visible(isolation))
          val (offset, ts) = spec match {
            case _: OffsetSpec.EarliestSpec     => (log.logStart, -1L)
            case _: OffsetSpec.LatestSpec       => (end, -1L)
            case _: OffsetSpec.MaxTimestampSpec =>
              var bestOffset = -1L
              var bestTs = Long.MinValue
              var found = false
              visibleEntries.foreach { e =>
                if (!found || e.timestamp > bestTs) {
                  bestOffset = e.offset
                  bestTs = e.timestamp
                  found = true
                }
              }
              if (found) (bestOffset, bestTs) else (-1L, -1L)
            case t: OffsetSpec.TimestampSpec    =>
              val at = SparkyAdminAccess.timestamp(t)
              visibleEntries.find(_.timestamp >= at).map(e => (e.offset, e.timestamp)).getOrElse((-1L, -1L))
            case other => throw new UnsupportedOperationException(s"sparky-kafka: OffsetSpec ${other.getClass.getSimpleName} is not supported")
          }
          new ListOffsetsResult.ListOffsetsResultInfo(offset, ts, java.util.Optional.empty[Integer]())
        })
      }.toMap
      new ListOffsetsResult(futures.asJava)
    }

    private def deleteRecords(toDelete: java.util.Map[TopicPartition, RecordsToDelete]): DeleteRecordsResult = {
      val futures = toDelete.asScala.map { case (tp, r) =>
        tp -> attempt(broker.synchronized {
          val log = broker.log(tp)
          val highWater = log.lastStable
          if (r.beforeOffset > highWater) {
            throw new OffsetOutOfRangeException(
              s"Requested offset ${r.beforeOffset} for $tp exceeds high watermark $highWater")
          }
          val before = if (r.beforeOffset < 0) highWater else r.beforeOffset
          if (before > log.logStart) {
            val kept = log.entries.filter(_.offset >= before)
            log.entries.clear()
            log.entries ++= kept
            log.logStart = before
          }
          new DeletedRecords(log.logStart)
        })
      }.toMap
      new DeleteRecordsResult(futures.asJava)
    }

    private def listGroupOffsets(specs: java.util.Map[String, ListConsumerGroupOffsetsSpec]): ListConsumerGroupOffsetsResult = {
      val futures = specs.asScala.map { case (group, spec) =>
        group -> attempt[java.util.Map[TopicPartition, OffsetAndMetadata]] {
          val all = broker.committedOffsets(group)
          Option(spec).flatMap(s => Option(s.topicPartitions)) match {
            case Some(only) => all.asScala.filter { case (tp, _) => only.contains(tp) }.asJava
            case None       => all
          }
        }
      }.toMap
      SparkyAdminAccess.listConsumerGroupOffsetsResult(futures)
    }
  }
}
