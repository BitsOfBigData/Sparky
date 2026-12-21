package com.bitsofbigdata.sparky

import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{ColumnarRule, SparkPlan}

/**
 * Sparky's session extensions. Registered explicitly by [[SparkySession.builder]] for every
 * non-stock profile; plain `SparkSession.builder()` sessions are never modified.
 */
@com.bitsofbigdata.sparky.InternalApi
class SparkyExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectColumnar(session => { SparkyExtensions.checkContext(session); SparkyColumnarRule })
    extensions.injectPostHocResolutionRule(_ => TypedArrayFix)
  }
}

@com.bitsofbigdata.sparky.Experimental
object SparkyExtensions {

  private lazy val _dockerKafka: SparkyDockerKafka =
    SparkyLibraries.load(classOf[SparkyDockerKafka], "SparkyExtensions.dockerKafka()", "sparky-kafka",
      needs = "kafka-clients (brought by spark-sql-kafka-0-10, or org.apache.kafka:kafka-clients)")

  /**
   * Pre-tuned real Kafka for tests (Docker via Testcontainers, or `connect(bootstrapServers)` to
   * an already-running broker), returning a [[KafkaBroker]].
   * Needs `sparky-kafka` (and `testcontainers-kafka` / `testcontainers` for Docker containers).
   */
  def dockerKafka(): SparkyDockerKafka = _dockerKafka

  @InternalApi
  def isInstalled(session: SparkSession): Boolean =
    org.apache.spark.sql.sparky.SparkSessionCompat.asClassic(session)
      .exists(_.sessionState.columnarRules.contains(SparkyColumnarRule))

  /** `patchedEngine` needs an [[InlineSparkContext]]; JVM options alone cannot provide one. */
  private def checkContext(session: SparkSession): Unit = {
    val inlineRequested = session.sparkContext.getConf.getOption(SparkyConf.InlineEnabled).exists(_.equalsIgnoreCase("true"))
    if (inlineRequested && !session.sparkContext.isInstanceOf[InlineSparkContext]) {
      throw new IllegalStateException(
        "sparky: inline execution (patchedEngine) needs an InlineSparkContext; create the session with " +
          "SparkySession.builder() (or drop the `inline` group)")
    }
  }
}

@com.bitsofbigdata.sparky.InternalApi
object SparkyColumnarRule extends ColumnarRule {
  override def preColumnarTransitions: Rule[SparkPlan] = plan =>
    DrainPythonRule(SingleStageRule(plan))
}
