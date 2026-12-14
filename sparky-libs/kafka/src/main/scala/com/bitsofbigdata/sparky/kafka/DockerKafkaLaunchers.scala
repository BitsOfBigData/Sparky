package com.bitsofbigdata.sparky.kafka

import java.{util => ju}
import java.nio.charset.StandardCharsets

import com.github.dockerjava.api.command.InspectContainerResponse
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.images.builder.Transferable
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.utility.DockerImageName

/** Tier 1 launcher: uses `org.testcontainers:testcontainers-kafka` (`KafkaContainer`). */
private[kafka] object TestcontainersKafkaLauncher {

  def start(cfg: DockerKafkaLaunchConfig): LaunchedKafkaContainer = {
    val container = new KafkaContainer(DockerImageName.parse(cfg.image))
    val env = DockerKafkaLauncher.FastBrokerEnv +
      ("KAFKA_NUM_PARTITIONS" -> cfg.defaultPartitions.toString) ++
      cfg.extraEnv
    env.foreach { case (k, v) => container.withEnv(k, v) }
    if (cfg.tmpfsEnabled) {
      container.withTmpFs(ju.Map.of("/tmp/kraft-combined-logs", s"rw,mode=1777,size=${cfg.tmpfsSize}"))
    }
    cfg.startupTimeout.foreach(container.withStartupTimeout)
    container.start()
    LaunchedKafkaContainer(container.getBootstrapServers, () => container.stop())
  }
}

/**
 * Tier 2 fallback launcher: uses only `org.testcontainers:testcontainers` (`GenericContainer`)
 * with single-node Apache Kafka KRaft configuration when `testcontainers-kafka` is absent.
 */
private[kafka] object GenericKafkaContainerLauncher {

  private val KafkaPort = 9092
  private val StartScript = "/tmp/testcontainers_start.sh"

  private final class FallbackKafkaContainer(cfg: DockerKafkaLaunchConfig)
      extends GenericContainer[FallbackKafkaContainer](DockerImageName.parse(cfg.image)) {

    withExposedPorts(KafkaPort)
    withCreateContainerCmdModifier(_.withEntrypoint("sh"))
    withCommand("-c", s"while [ ! -f $StartScript ]; do sleep 0.1; done; $StartScript")
    waitingFor(Wait.forLogMessage(".*Transitioning from RECOVERY to RUNNING.*", 1))

    private val kraftDefaults: Map[String, String] = Map(
      "CLUSTER_ID"                                     -> "4L6g3nShT-eMCtK--X86sw",
      "KAFKA_NODE_ID"                                  -> "1",
      "KAFKA_PROCESS_ROLES"                            -> "broker,controller",
      "KAFKA_LISTENERS"                                -> s"PLAINTEXT://:$KafkaPort,BROKER://:9093,CONTROLLER://:9094",
      "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP"           -> "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,BROKER:PLAINTEXT",
      "KAFKA_CONTROLLER_QUORUM_VOTERS"                 -> "1@localhost:9094",
      "KAFKA_CONTROLLER_LISTENER_NAMES"                -> "CONTROLLER",
      "KAFKA_INTER_BROKER_LISTENER_NAME"               -> "BROKER",
      "KAFKA_LOG_DIRS"                                 -> "/tmp/kraft-combined-logs",
      "KAFKA_NUM_PARTITIONS"                           -> cfg.defaultPartitions.toString
    ) ++ DockerKafkaLauncher.FastBrokerEnv ++ cfg.extraEnv

    kraftDefaults.foreach { case (k, v) => withEnv(k, v) }
    if (cfg.tmpfsEnabled) {
      withTmpFs(ju.Map.of("/tmp/kraft-combined-logs", s"rw,mode=1777,size=${cfg.tmpfsSize}"))
    }
    cfg.startupTimeout.foreach(withStartupTimeout)

    override protected def containerIsStarting(containerInfo: InspectContainerResponse): Unit = {
      val advertised = s"PLAINTEXT://$getHost:${getMappedPort(KafkaPort)},BROKER://localhost:9093"
      val script = s"#!/bin/sh\nexport KAFKA_ADVERTISED_LISTENERS=$advertised\nexec /etc/kafka/docker/run\n"
      copyFileToContainer(Transferable.of(script.getBytes(StandardCharsets.UTF_8), 0x1ff), StartScript)
    }

    def bootstrapServers: String = s"$getHost:${getMappedPort(KafkaPort)}"
  }

  def start(cfg: DockerKafkaLaunchConfig): LaunchedKafkaContainer = {
    val container = new FallbackKafkaContainer(cfg)
    container.start()
    LaunchedKafkaContainer(container.bootstrapServers, () => container.stop())
  }
}
