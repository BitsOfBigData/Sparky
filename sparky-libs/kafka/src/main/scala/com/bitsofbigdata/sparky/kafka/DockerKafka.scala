package com.bitsofbigdata.sparky.kafka

import java.{util => ju}
import java.time.Duration

import com.bitsofbigdata.sparky.internal.JavaCompat._
import scala.util.control.NonFatal

import com.bitsofbigdata.sparky.{DockerKafkaBuilder, KafkaBroker, KafkaImage, SparkyDockerKafka}
import org.slf4j.LoggerFactory

/**
 * Direct Scala/Java entry point for pre-tuned real Kafka (Docker via Testcontainers, or
 * [[connect]] to an already-running broker), returning the same [[KafkaBroker]] interface as
 * `SparkyExtensions.InMemoryKafka`. Also exposed as `SparkyExtensions.dockerKafka()`.
 */
object DockerKafka extends SparkyDockerKafka {

  override def container(image: KafkaImage): DockerKafkaBuilder =
    new DockerKafkaBuilderImpl(image)

  override def connect(bootstrapServers: String): KafkaBroker = {
    require(bootstrapServers != null && bootstrapServers.trim.nonEmpty, "bootstrapServers must not be blank")
    new RealKafkaBroker(bootstrapServers.trim, defaultPartitions = 1, onClose = () => ())
  }
}

/** `ServiceLoader` provider for `SparkyExtensions.dockerKafka()`. */
final class DockerKafkaSupport extends SparkyDockerKafka {
  override def container(image: KafkaImage): DockerKafkaBuilder = DockerKafka.container(image)
  override def connect(bootstrapServers: String): KafkaBroker   = DockerKafka.connect(bootstrapServers)
}

private[kafka] final class DockerKafkaBuilderImpl(image: KafkaImage) extends DockerKafkaBuilder {

  private var tmpfsEnabled: Boolean = true
  private var tmpfsSize: String = "256m"
  private var extraEnv: Map[String, String] = Map.empty
  private var defaultPartitions: Int = 1
  private var startupTimeout: Option[Duration] = None

  override def withTmpfs(enabled: Boolean): DockerKafkaBuilder = { tmpfsEnabled = enabled; this }

  override def withTmpfsSize(size: String): DockerKafkaBuilder = {
    require(size != null && size.trim.nonEmpty, "tmpfsSize must not be blank")
    tmpfsSize = size.trim
    this
  }

  override def withEnv(key: String, value: String): DockerKafkaBuilder = {
    extraEnv += (key -> value)
    this
  }

  override def withEnv(env: ju.Map[String, String]): DockerKafkaBuilder = {
    extraEnv ++= env.asScala
    this
  }

  override def withPartitions(partitions: Int): DockerKafkaBuilder = {
    require(partitions >= 1, s"defaultPartitions must be >= 1, got $partitions")
    defaultPartitions = partitions
    this
  }

  override def withStartupTimeout(timeout: Duration): DockerKafkaBuilder = {
    startupTimeout = Option(timeout)
    this
  }

  override def start(): KafkaBroker = {
    val cfg = DockerKafkaLaunchConfig(
      image = image.image(),
      tmpfsEnabled = tmpfsEnabled,
      tmpfsSize = tmpfsSize,
      defaultPartitions = defaultPartitions,
      extraEnv = extraEnv,
      startupTimeout = startupTimeout)
    val launched = DockerKafkaLauncher.launch(cfg)
    new RealKafkaBroker(launched.bootstrapServers, defaultPartitions, launched.stop)
  }
}

private[kafka] final case class DockerKafkaLaunchConfig(
    image: String,
    tmpfsEnabled: Boolean,
    tmpfsSize: String,
    defaultPartitions: Int,
    extraEnv: Map[String, String],
    startupTimeout: Option[Duration])

private[kafka] final case class LaunchedKafkaContainer(bootstrapServers: String, stop: () => Unit)

/**
 * 3-tier Testcontainers resolution (all Testcontainers classes loaded lazily so `connect(...)`
 * and `InMemoryKafka` work with zero Testcontainers dependency):
 *  1. `org.testcontainers:testcontainers-kafka` (`KafkaContainer`) -> preferred;
 *  2. `org.testcontainers:testcontainers` (`GenericContainer`) -> WARN + built-in KRaft fallback;
 *  3. neither on classpath -> readable `IllegalStateException` with sbt/Gradle/Maven snippets.
 */
private[kafka] object DockerKafkaLauncher {

  private val log = LoggerFactory.getLogger(getClass)

  private val KafkaContainerClass   = "org.testcontainers.kafka.KafkaContainer"
  private val GenericContainerClass = "org.testcontainers.containers.GenericContainer"

  private[kafka] val FastBrokerEnv: Map[String, String] = Map(
    "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS"           -> "0",
    "KAFKA_LOG_INDEX_SIZE_MAX_BYTES"                   -> "65536",
    "KAFKA_LOG_PREALLOCATE"                            -> "false",
    "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR"           -> "1",
    "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR"   -> "1",
    "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR"              -> "1"
  )

  private def classPresent(name: String, cl: ClassLoader): Boolean =
    try { Class.forName(name, false, cl); true }
    catch { case NonFatal(_) | _: LinkageError => false }

  private[kafka] def resolveBackend(cl: ClassLoader): String =
    if (classPresent(KafkaContainerClass, cl)) "testcontainers-kafka"
    else if (classPresent(GenericContainerClass, cl)) "testcontainers-generic"
    else "none"

  private[kafka] def missingTestcontainersMessage: String =
    """sparky-kafka: DockerKafka requires Testcontainers on the test classpath. Add testcontainers-kafka:
      |  sbt:    "org.testcontainers" % "testcontainers-kafka" % "2.0.5" % Test
      |  Gradle: testImplementation("org.testcontainers:testcontainers-kafka:2.0.5")
      |  Maven:  <dependency><groupId>org.testcontainers</groupId><artifactId>testcontainers-kafka</artifactId><version>2.0.5</version><scope>test</scope></dependency>
      |(or use SparkyExtensions.dockerKafka().connect(bootstrapServers) for an existing broker, or SparkyExtensions.InMemoryKafka.newBroker() without Docker)""".stripMargin

  private[kafka] def genericFallbackWarning: String =
    """sparky-kafka: org.testcontainers:testcontainers-kafka is not on the classpath; falling back to GenericContainer for Apache Kafka KRaft.
      |For best compatibility across Kafka images, add testcontainers-kafka:
      |  sbt:    "org.testcontainers" % "testcontainers-kafka" % "2.0.5" % Test
      |  Gradle: testImplementation("org.testcontainers:testcontainers-kafka:2.0.5")
      |  Maven:  <dependency><groupId>org.testcontainers</groupId><artifactId>testcontainers-kafka</artifactId><version>2.0.5</version><scope>test</scope></dependency>""".stripMargin

  def launch(cfg: DockerKafkaLaunchConfig): LaunchedKafkaContainer = {
    val cl = Option(Thread.currentThread().getContextClassLoader).getOrElse(getClass.getClassLoader)
    resolveBackend(cl) match {
      case "testcontainers-kafka" =>
        TestcontainersKafkaLauncher.start(cfg)
      case "testcontainers-generic" =>
        log.warn(genericFallbackWarning)
        GenericKafkaContainerLauncher.start(cfg)
      case _ =>
        throw new IllegalStateException(missingTestcontainersMessage)
    }
  }
}
