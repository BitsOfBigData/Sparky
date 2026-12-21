package com.bitsofbigdata.sparky.testkit

import java.security.SecureRandom

import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.images.builder.Transferable
import org.testcontainers.utility.DockerImageName

/** An S3-compatible object store for tests, with the Hadoop S3A settings to reach it. */
@com.bitsofbigdata.sparky.Experimental
trait S3TestStore {
  def endpoint: String
  def region: String
  def accessKey: String
  def secretKey: String
  def bucket: String

  /** `s3a://<bucket>` */
  def bucketUri: String = s"s3a://$bucket"

  /** Hadoop settings (`fs.s3a.*`) for S3A against this store. */
  def hadoopSettings: Map[String, String] = Map(
    "fs.s3a.impl"                     -> "org.apache.hadoop.fs.s3a.S3AFileSystem",
    "fs.s3a.endpoint"                 -> endpoint,
    "fs.s3a.endpoint.region"          -> region,
    "fs.s3a.access.key"               -> accessKey,
    "fs.s3a.secret.key"               -> secretKey,
    "fs.s3a.aws.credentials.provider" -> "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
    "fs.s3a.path.style.access"        -> "true",
    "fs.s3a.connection.ssl.enabled"   -> "false"
  )

  /** The same settings as Spark settings (`spark.hadoop.fs.s3a.*`), for a session builder. */
  def sparkSettings: Map[String, String] = hadoopSettings.map { case (k, v) => s"spark.hadoop.$k" -> v }
}

/**
 * [[https://garagehq.deuxfleurs.fr Garage]] in a single-node container
 * (`garage server --single-node --default-bucket`): a ready layout, one access key and one bucket,
 * up in about a second. Data lives inside the container (no volumes).
 */
@com.bitsofbigdata.sparky.InternalApi
class GarageContainer(image: String = GarageContainer.DefaultImage, val bucket: String = "test")
    extends GenericContainer[GarageContainer](DockerImageName.parse(image)) with S3TestStore {

  val region: String    = "garage"
  val accessKey: String = "GK" + GarageContainer.hex(12)
  val secretKey: String = GarageContainer.hex(32)

  withCopyToContainer(Transferable.of(GarageContainer.config(GarageContainer.hex(32), region)), "/etc/garage.toml")
  withEnv("GARAGE_DEFAULT_ACCESS_KEY", accessKey)
  withEnv("GARAGE_DEFAULT_SECRET_KEY", secretKey)
  withEnv("GARAGE_DEFAULT_BUCKET", bucket)
  withCommand("/garage", "server", "--single-node", "--default-bucket")
  withExposedPorts(GarageContainer.S3Port)
  waitingFor(Wait.forLogMessage(".*S3 API server listening.*", 1))

  def endpoint: String = s"http://$getHost:${getMappedPort(GarageContainer.S3Port)}"
}

@com.bitsofbigdata.sparky.InternalApi
object GarageContainer {
  val DefaultImage = "dxflrs/garage:v2.4.1"
  val S3Port: Integer = 3900

  private val random = new SecureRandom()

  private def hex(bytes: Int): String = {
    val b = new Array[Byte](bytes)
    random.nextBytes(b)
    b.map("%02x".format(_)).mkString
  }

  private def config(rpcSecret: String, region: String): String =
    s"""metadata_dir = "/var/lib/garage/meta"
       |data_dir = "/var/lib/garage/data"
       |db_engine = "sqlite"
       |replication_factor = 1
       |rpc_bind_addr = "[::]:3901"
       |rpc_public_addr = "127.0.0.1:3901"
       |rpc_secret = "$rpcSecret"
       |
       |[s3_api]
       |s3_region = "$region"
       |api_bind_addr = "[::]:$S3Port"
       |root_domain = ".s3.garage.localhost"
       |""".stripMargin
}
