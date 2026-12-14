package com.bitsofbigdata.sparky

import org.apache.spark.sql.{SparkSession, SparkSessionExtensions, SparkSessionExtensionsProvider}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{ColumnarRule, SparkPlan}

/**
 * Sparky's session extensions. Spark's session builder loads them by itself through
 * `META-INF/services/org.apache.spark.sql.SparkSessionExtensionsProvider`, into every session,
 * so every rule is inert until a profile switches it on ([[SparkyConf]]):
 *
 *  - `SparkySession.builder()` applies the profile's settings;
 *  - unchanged `SparkSession.builder().getOrCreate()` code gets them as JVM options
 *    (`Profile.javaOptions`, printed by [[PrintJavaOptions]]).
 */
class SparkyExtensions extends SparkSessionExtensionsProvider {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectColumnar(session => { SparkyExtensions.checkContext(session); SparkyColumnarRule })
    extensions.injectPostHocResolutionRule(_ => TypedArrayFix)
  }
}

object SparkyExtensions {

  /**
   * In-memory Kafka for tests: Kafka's `Producer`, `Consumer` and `Admin` on one in-JVM store (see
   * [[SparkyKafka]]). Needs the module `sparky-kafka` (and kafka-clients, which
   * spark-sql-kafka-0-10 brings); without it, the first use fails with the dependency to add.
   */
  lazy val InMemoryKafka: SparkyKafka =
    SparkyLibraries.load(classOf[SparkyKafka], "SparkyExtensions.InMemoryKafka", "sparky-kafka",
      needs = "kafka-clients (brought by spark-sql-kafka-0-10, or org.apache.kafka:kafka-clients)")

  private lazy val _dockerKafka: SparkyDockerKafka =
    SparkyLibraries.load(classOf[SparkyDockerKafka], "SparkyExtensions.dockerKafka()", "sparky-kafka",
      needs = "kafka-clients (brought by spark-sql-kafka-0-10, or org.apache.kafka:kafka-clients)")

  /**
   * Pre-tuned real Kafka for tests (Docker via Testcontainers, or `connect(bootstrapServers)` to
   * an already-running broker), returning the same [[KafkaBroker]] interface as [[InMemoryKafka]].
   * Needs `sparky-kafka` (and `testcontainers-kafka` / `testcontainers` for Docker containers).
   */
  def dockerKafka(): SparkyDockerKafka = _dockerKafka

  def isInstalled(session: SparkSession): Boolean = session match {
    case classic: org.apache.spark.sql.classic.SparkSession =>
      classic.sessionState.columnarRules.contains(SparkyColumnarRule)
    case _ => false
  }

  /** `patchedEngine` needs an [[InlineSparkContext]]; JVM options alone cannot provide one. */
  private def checkContext(session: SparkSession): Unit = {
    val inlineRequested = session.sparkContext.getConf.getOption(SparkyConf.InlineEnabled).exists(_.equalsIgnoreCase("true"))
    if (inlineRequested && !session.sparkContext.isInstanceOf[InlineSparkContext]) {
      throw new IllegalStateException(
        "sparky: inline execution (patchedEngine) needs its own SparkContext; create the session with " +
          "SparkySession.builder() (JVM options can activate singleNodeConfig and planRewrites only, or drop the `inline` group)")
    }
  }
}

object SparkyColumnarRule extends ColumnarRule {
  override def preColumnarTransitions: Rule[SparkPlan] = plan =>
    DrainPythonRule(SingleStageRule(plan))
}
