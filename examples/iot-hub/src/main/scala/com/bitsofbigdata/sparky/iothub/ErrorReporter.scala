package com.bitsofbigdata.sparky.iothub

import java.util.Properties

import scala.util.control.NonFatal

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.kafka.clients.producer.{KafkaProducer, Producer, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer
import org.apache.spark.TaskContext

/**
 * Creates the error producer where it is used: on an executor, inside a task. A Kafka producer is
 * not serializable, so Spark cannot ship one into a `flatMap`; it ships this factory instead
 * (a Scala function, serializable as long as it captures only serializable values).
 */
trait ErrorProducerFactory extends Serializable {
  def create(): Producer[String, String]
}

object ErrorProducerFactory {

  /** A real `KafkaProducer` (production). */
  def kafka(bootstrapServers: String): ErrorProducerFactory = () => new KafkaProducer[String, String](properties(bootstrapServers))

  /** The settings of the error producer. */
  def properties(bootstrapServers: String): Properties = {
    val props = new Properties()
    props.put("bootstrap.servers", bootstrapServers)
    props.put("key.serializer", classOf[StringSerializer].getName)
    props.put("value.serializer", classOf[StringSerializer].getName)
    props.put("acks", "all")
    props
  }
}

/**
 * Sends a message to the error topic when a typed function throws, and drops the input, so one
 * bad record cannot fail the task, and with it the query, again on every restart.
 *
 * Error message (key = `topic/partition/offset` of the input):
 * `{"topic","partition","offset","ingressTimestamp","input","error","message"}`.
 */
final class ErrorReporter(errorsTopic: String, producers: ErrorProducerFactory) extends Serializable {

  /**
   * `f` for `Dataset.mapPartitions`: like `flatMap(f)`, but an exception of `f` is sent to the
   * error topic. The producer is created on the first error of a task and closed when the task ends.
   */
  def flatMap[A <: IotMessage, B](f: A => Iterator[B]): Iterator[A] => Iterator[B] = { inputs =>
    var producer: Producer[String, String] = null
    def errorProducer(): Producer[String, String] = {
      if (producer == null) {
        producer = producers.create()
        val created = producer
        Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit](_ => created.close()))
      }
      producer
    }
    inputs.flatMap { input =>
      // Evaluated here, so that a lazy `f` cannot throw later, outside the try.
      try f(input).toVector
      catch {
        case NonFatal(e) =>
          // Waits for the broker: the error is stored before the input is dropped.
          errorProducer().send(ErrorReporter.record(errorsTopic, input, e)).get()
          Vector.empty
      }
    }
  }
}

object ErrorReporter {

  private val mapper = new ObjectMapper()

  def record(errorsTopic: String, input: IotMessage, e: Throwable): ProducerRecord[String, String] = {
    val json = mapper.createObjectNode()
      .put("topic", input.topic)
      .put("partition", input.partition)
      .put("offset", input.offset)
      .put("ingressTimestamp", input.ingressTimestamp.toString)
      .put("input", input.toString)
      .put("error", e.getClass.getName)
      .put("message", e.getMessage)
    new ProducerRecord[String, String](errorsTopic, s"${input.topic}/${input.partition}/${input.offset}", mapper.writeValueAsString(json))
  }
}
