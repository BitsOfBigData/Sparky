// Not used: the testkit tests run on Sparky's in-memory Kafka (a broker per hub, see IotHubSuite).
// Kept, commented out, for reference: the Kafka-in-Docker setup these tests used before.
//
// package com.bitsofbigdata.sparky.iothub
// package sparkytestkit
//
// import java.nio.charset.StandardCharsets
// import java.time.Instant
// import java.util.Properties
//
// import scala.jdk.CollectionConverters._
//
// import org.apache.kafka.clients.admin.{AdminClient, NewTopic}
// import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
// import org.apache.kafka.common.serialization.ByteArraySerializer
// import org.testcontainers.kafka.KafkaContainer
// import org.testcontainers.utility.DockerImageName
//
// /** One Kafka broker per test JVM (testcontainers, `apache/kafka-native`), removed when the JVM exits. */
// object KafkaTestCluster {
//
//   val Image = "apache/kafka-native:4.1.1"
//
//   lazy val container: KafkaContainer = {
//     val c = new KafkaContainer(DockerImageName.parse(Image))
//     c.start()
//     c
//   }
//
//   def bootstrapServers: String = container.getBootstrapServers
//
//   /**
//    * Spark's Kafka consumer waits up to `fetch.max.wait.ms` (default 500 ms) at the end of a
//    * topic, i.e. on every micro-batch of the tests; 10 ms makes the whole suite ~25% faster.
//    */
//   val consumerOptions: Map[String, String] = Map("kafka.fetch.max.wait.ms" -> "10")
//
//   private lazy val producer: KafkaProducer[Array[Byte], Array[Byte]] = {
//     val props = new Properties()
//     props.put("bootstrap.servers", bootstrapServers)
//     props.put("key.serializer", classOf[ByteArraySerializer].getName)
//     props.put("value.serializer", classOf[ByteArraySerializer].getName)
//     props.put("acks", "all")
//     props.put("linger.ms", "0") // tests send one record at a time and wait for it
//     new KafkaProducer[Array[Byte], Array[Byte]](props)
//   }
//
//   private lazy val admin: AdminClient = {
//     val props = new Properties()
//     props.put("bootstrap.servers", bootstrapServers)
//     AdminClient.create(props)
//   }
//
//   def createTopics(names: String*): Unit =
//     admin.createTopics(names.map(n => new NewTopic(n, 1, 1.toShort)).asJava).all().get()
//
//   /** Sends `value` with an explicit record timestamp (the hub's ingress timestamp). */
//   def send(topic: String, key: String, value: String, timestamp: Instant): Unit =
//     producer.send(new ProducerRecord[Array[Byte], Array[Byte]](topic, null, timestamp.toEpochMilli,
//       key.getBytes(StandardCharsets.UTF_8), value.getBytes(StandardCharsets.UTF_8))).get()
// }
