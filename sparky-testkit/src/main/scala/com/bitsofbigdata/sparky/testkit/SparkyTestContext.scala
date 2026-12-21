package com.bitsofbigdata.sparky.testkit

import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import java.util.function.Consumer

import com.bitsofbigdata.sparky.{Profile, SparkyExtensions}
import org.apache.spark.sparky.SparkInternals
import org.apache.spark.sql.SparkSession

/** One environment per runtime. Individual test scopes own their session and resources. */
@com.bitsofbigdata.sparky.Experimental
final class SparkyTestContext private (
    val profile: Profile,
    private[testkit] val settings: Map[String, String],
    private[testkit] val cleanup: Cleanup,
    private[testkit] val exclusive: Boolean,
    private[testkit] val resetBroker: Boolean,
    private[testkit] val privateSchema: Boolean,
    private val endpoint: Option[String],
    private val creationSite: Exception) {

  private val runId = "sp_" + UUID.randomUUID().toString.replace("-", "").take(16)
  private val sequence = new AtomicLong()
  private var running = 0
  private var destroyed = false
  private var server: TestKafkaServer = _
  private var ownedSession: SparkSession = _

  private def checkOpen(): Unit =
    if (destroyed) throw new IllegalStateException("SparkyTestContext was destroyed")

  private[testkit] def kafkaServer: TestKafkaServer = synchronized {
    checkOpen()
    if (server == null) {
      val docker = SparkyExtensions.dockerKafka()
      val broker = endpoint.fold(docker.start())(docker.connect)
      try server = new TestKafkaServer(broker)
      catch { case t: Throwable => broker.close(); throw t }
    }
    server
  }

  private def session(): SparkSession = synchronized {
    checkOpen()
    val existed = SparkInternals.activeContext.isDefined
    val root = SparkyTestSession.getOrCreate(profile, settings)
    if (!existed) ownedSession = root
    root.newSession()
  }

  def openTest(): SparkyTestScope = openTest("")
  def openTest(displayName: String): SparkyTestScope = {
    synchronized {
      checkOpen()
      if (exclusive && running != 0)
        throw new IllegalStateException("Exclusive SparkyTestContext already has an active test")
      running += 1
    }
    val id = runId + "_" + sequence.incrementAndGet()
    try new SparkyTestScope(this, id, displayName, session())
    catch { case error: Throwable => release(); throw error }
  }

  private[testkit] def release(): Unit = synchronized { running -= 1 }

  def withSparky(body: Consumer[SparkyTestScope]): Unit = withSparky("", body)
  def withSparky(displayName: String, body: Consumer[SparkyTestScope]): Unit =
    run(displayName)(t => body.accept(t))

  def run[A](displayName: String)(body: SparkyTestScope => A): A = {
    val scope = openTest(displayName)
    var failure: Throwable = null
    try body(scope)
    catch { case t: Throwable => failure = t; throw t }
    finally {
      try scope.finish(failure != null)
      catch {
        case t: Throwable if failure != null => failure.addSuppressed(t)
      }
    }
  }

  /** Refuse teardown while any scope is using this context. Never stop a borrowed SparkContext. */
  def destroy(): Unit = SparkyTestContext.destroy(this)

  private def shutdown(): Unit = synchronized {
    if (running != 0) throw new IllegalStateException(s"Cannot destroy SparkyTestContext with $running active tests")
    destroyed = true
    try { if (server != null) server.close() }
    finally { if (ownedSession != null) SparkyTestSession.stopOwned(ownedSession) }
  }
}

@com.bitsofbigdata.sparky.Experimental
object SparkyTestContext {
  private var active: SparkyTestContext = _
  def builder(): Builder = new Builder
  private[testkit] def adapterProfile: Profile = synchronized {
    if (active == null) SparkyTestSession.defaultProfile else active.profile
  }
  def isInitialized(): Boolean = synchronized { active != null }
  def current(): SparkyTestContext = synchronized {
    if (active == null) throw new IllegalStateException("Use SparkyTestContext.builder().build() first")
    active
  }

  private def destroy(ctx: SparkyTestContext): Unit = synchronized {
    if (active eq ctx) {
      try ctx.shutdown()
      finally if (ctx.destroyed) active = null
    }
  }

  /** Used by framework adapters when no context has been explicitly configured. */
  @com.bitsofbigdata.sparky.InternalApi
  def forTests(profile: Profile): SparkyTestContext = forTests(profile, Map.empty)
  private[testkit] def forTests(profile: Profile, conf: Map[String, String]): SparkyTestContext = synchronized {
    if (active == null) builder().profile(profile).config(conf).build()
    else {
      require(active.profile == profile && conf.forall { case (k,v) => active.settings.get(k).contains(v) },
        "Test configuration conflicts with the active SparkyTestContext")
      active
    }
  }

  @com.bitsofbigdata.sparky.Experimental
  final class Builder private[SparkyTestContext] () {
    private var selected = SparkyTestSession.defaultProfile
    private var settings = Map.empty[String, String]
    private var policy = Cleanup.defaults()
    private var exclusiveMode = false
    private var reset = false
    private var schema = true
    private var endpoint = Option.empty[String]

    def profile(value: Profile): Builder = { selected = java.util.Objects.requireNonNull(value); this }
    def master(value: String): Builder = config("spark.master", value)
    def config(key: String, value: String): Builder = { settings += key -> value; this }
    def config(key: String, value: Int): Builder = config(key, value.toString)
    def config(key: String, value: Boolean): Builder = config(key, value.toString)
    def config(values: Map[String, String]): Builder = { settings ++= values; this }
    def cleanup(value: Cleanup): Builder = { policy = java.util.Objects.requireNonNull(value); this }
    def privateSchema(value: Boolean): Builder = { schema = value; this }
    def exclusive(value: Boolean): Builder = { exclusiveMode = value; this }
    /** Default: lazily start a single native Docker broker when a test first accesses kafka. */
    def kafkaDocker(): Builder = { endpoint = None; this }
    def kafkaConnect(address: String): Builder = {
      require(address.trim.nonEmpty, "Kafka address must be non-empty")
      endpoint = Some(address)
      this
    }
    def resetBrokerBetweenTests(value: Boolean): Builder = { reset = value; this }

    def build(): SparkyTestContext = SparkyTestContext.synchronized {
      if (active != null) throw new IllegalStateException(
        "A SparkyTestContext is already active. Reuse SparkyTestContext.current() or call destroy() first.",
        active.creationSite)
      require(!reset || (exclusiveMode && endpoint.isEmpty),
        "resetBrokerBetweenTests requires exclusive(true) and a Sparky-owned Docker broker")
      active = new SparkyTestContext(selected, settings, policy, exclusiveMode, reset, schema,
        endpoint, new Exception("First SparkyTestContext created here"))
      active
    }
  }
}
