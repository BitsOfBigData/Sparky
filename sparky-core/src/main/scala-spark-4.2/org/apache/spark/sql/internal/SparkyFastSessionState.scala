package org.apache.spark.sql.internal

import com.bitsofbigdata.sparky.SparkyConf
import org.apache.spark.sql.catalyst.analysis.{AnalysisContext, Analyzer}
import org.apache.spark.sql.catalyst.analysis.resolver.ResolverExtension
import org.apache.spark.sql.catalyst.optimizer.Optimizer
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.{Rule, SparkyFastRuleExec}
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.execution.SparkOptimizer

/**
 * Installs [[SparkyFastSessionStateBuilder]] on a `classic.SparkSession` (in-memory catalog only).
 * Propagates automatically to `cloneSession()` (Structured Streaming, Delta) via `newBuilder`.
 */
@com.bitsofbigdata.sparky.InternalApi
object SparkyFastSessionStateInstaller {

  def install(session: SparkSession): Unit = {
    if (session.sparkContext.conf.get("spark.sql.catalogImplementation", "in-memory") != "in-memory") {
      return
    }
    val current = session.sessionState
    if (withoutLateInstall(current.analyzer).isInstanceOf[SparkyFastAnalyzer]) return

    val custom = new SparkyFastSessionStateBuilder(session, None).build()
    replaceState(session, custom)
  }

  private def replaceState(session: SparkSession, state: SessionState): Unit = {
    val field = classOf[SparkSession].getDeclaredField("sessionState")
    field.setAccessible(true)
    field.set(session, state)
  }

  // Set while Sparky itself asks for a stock analyzer, which calls installLate through its rules.
  private val building = new ThreadLocal[java.lang.Boolean]

  private[internal] def withoutLateInstall[T](body: => T): T = {
    val outer = building.get()
    building.set(true)
    try body finally building.set(outer)
  }

  /**
   * For sessions from `newSession()`, which Spark gives a stock state. `SparkySession` injects a
   * resolution rule whose builder calls this when the stock analyzer is first built. The new state
   * shares everything with the stock one (settings, functions, catalogs, temporary views) except
   * the analyzer and the optimizer.
   */
  def installLate(session: SparkSession): Unit =
    if (building.get() == null &&
        session.sparkContext.conf.get("spark.sql.catalogImplementation", "in-memory") == "in-memory" &&
        SparkyConf.fastRuleExecEnabled(session.sessionState.conf)) {
      replaceState(session, new SparkyLateSessionStateBuilder(session, session.sessionState).build())
    }

  def isInstalled(session: org.apache.spark.sql.SparkSession): Boolean = session match {
    case classic: SparkSession => classic.sessionState.analyzer.isInstanceOf[SparkyFastAnalyzer]
    case _ => false
  }
}

private[internal] trait SparkyFastAnalyzer

private[internal] class SparkyFastSessionStateBuilder(
    session: SparkSession,
    parentState: Option[SessionState])
  extends SessionStateBuilder(session, parentState) {

  override protected def newBuilder: NewBuilder = new SparkyFastSessionStateBuilder(_, _)

  protected def baseAnalyzer: Analyzer = SparkyFastSessionStateInstaller.withoutLateInstall(super.analyzer)

  private def runWithConf[T](sqlConf: SQLConf)(thunk: => T): T =
    SQLConf.getExistingConfIfSet match {
      case Some(outer) if outer ne sqlConf => thunk
      case _ => SQLConf.withExistingConf(sqlConf) { thunk }
    }

  override protected def analyzer: Analyzer = {
    val base = baseAnalyzer
    val sqlConf = conf

    def buildAnalyzer(cm: CatalogManager): Analyzer =
      new Analyzer(cm, sharedRelationCache, Some(sqlConf)) with SparkyFastAnalyzer {
        override val hintResolutionRules: Seq[Rule[LogicalPlan]] = base.hintResolutionRules
        override val singlePassResolverExtensions: Seq[ResolverExtension] = base.singlePassResolverExtensions
        override val singlePassMetadataResolverExtensions: Seq[ResolverExtension] = base.singlePassMetadataResolverExtensions
        override val singlePassPostHocResolutionRules: Seq[Rule[LogicalPlan]] = base.singlePassPostHocResolutionRules
        override val singlePassExtendedResolutionChecks: Seq[LogicalPlan => Unit] = base.singlePassExtendedResolutionChecks
        override val extendedResolutionRules: Seq[Rule[LogicalPlan]] = base.extendedResolutionRules
        override val postHocResolutionRules: Seq[Rule[LogicalPlan]] = base.postHocResolutionRules
        override val extendedCheckRules: Seq[LogicalPlan => Unit] = base.extendedCheckRules

        override def withCatalogManager(newCatalogManager: CatalogManager): Analyzer =
          buildAnalyzer(newCatalogManager)

        override def execute(plan: LogicalPlan): LogicalPlan = {
          val activeConf = SQLConf.getExistingConfIfSet.getOrElse(sqlConf)
          if (SparkyConf.fastRuleExecEnabled(activeConf) && SparkyFastRuleExec.canRun(activeConf)) {
            AnalysisContext.withNewAnalysisContext {
              runWithConf(sqlConf) {
                val res = SparkyFastRuleExec.execute(batches, "Analyzer", plan, SQLConf.get)
                if (res != null) res else super.execute(plan)
              }
            }
          } else {
            super.execute(plan)
          }
        }
      }

    buildAnalyzer(catalogManager)
  }

  override protected def optimizer: Optimizer = {
    val sqlConf = conf

    // Call custom*Rules on every batches evaluation (matching BaseSessionStateBuilder) so stateful
    // extension rules like Delta's PrepareDeltaScan get a fresh instance per query.
    new SparkOptimizer(catalogManager, catalog, experimentalMethods) {
      override def earlyScanPushDownRules: Seq[Rule[LogicalPlan]] =
        super.earlyScanPushDownRules ++ customEarlyScanPushDownRules

      override def preCBORules: Seq[Rule[LogicalPlan]] =
        super.preCBORules ++ customPreCBORules

      override def extendedOperatorOptimizationRules: Seq[Rule[LogicalPlan]] =
        super.extendedOperatorOptimizationRules ++ customOperatorOptimizationRules

      override def execute(plan: LogicalPlan): LogicalPlan = {
        val activeConf = SQLConf.getExistingConfIfSet.getOrElse(sqlConf)
        if (SparkyConf.fastRuleExecEnabled(activeConf) && SparkyFastRuleExec.canRun(activeConf)) {
          runWithConf(sqlConf) {
            val res = SparkyFastRuleExec.execute(batches, "Optimizer", plan, SQLConf.get)
            if (res != null) res else super.execute(plan)
          }
        } else {
          super.execute(plan)
        }
      }
    }
  }
}

/** The state of a `newSession()`: the parts of `existing`, with Sparky's analyzer and optimizer. */
private[internal] final class SparkyLateSessionStateBuilder(session: SparkSession, existing: SessionState)
  extends SparkyFastSessionStateBuilder(session, Some(existing)) {

  override protected lazy val conf: SQLConf = existing.conf
  override protected lazy val experimentalMethods = existing.experimentalMethods
  override protected lazy val functionRegistry = existing.functionRegistry
  override protected lazy val tableFunctionRegistry = existing.tableFunctionRegistry
  override protected lazy val catalog = existing.catalog
  override protected lazy val sqlParser = existing.sqlParser
  override protected lazy val resourceLoader = existing.resourceLoader
  override protected lazy val dataSourceManager = existing.dataSourceManager
  override protected lazy val catalogManager = existing.catalogManager.asInstanceOf[org.apache.spark.sql.connector.catalog.DefaultCatalogManager]
  override protected def udfRegistration = existing.udfRegistration
  override protected def udtfRegistration = existing.udtfRegistration
  override protected def planner = existing.planner
  override protected def streamingQueryManager = existing.streamingQueryManager
  override protected def listenerManager = existing.listenerManager
  override protected def columnarRules = existing.columnarRules
  override protected def adaptiveRulesHolder = existing.adaptiveRulesHolder
  override protected def planNormalizationRules = existing.planNormalizationRules
  override protected def dataSourceRegistration = existing.dataSourceRegistration
  override protected def artifactManager = existing.artifactManager
  override private[spark] def streamingCheckpointManager = existing.streamingCheckpointManager
  override protected def baseAnalyzer: Analyzer = existing.analyzer
}
