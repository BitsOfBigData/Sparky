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
    if (current.analyzer.isInstanceOf[SparkyFastAnalyzer]) return

    val custom = new SparkyFastSessionStateBuilder(session, None).build()
    val field = classOf[SparkSession].getDeclaredField("sessionState")
    field.setAccessible(true)
    field.set(session, custom)
  }

  def isInstalled(session: org.apache.spark.sql.SparkSession): Boolean = session match {
    case classic: SparkSession => classic.sessionState.analyzer.isInstanceOf[SparkyFastAnalyzer]
    case _ => false
  }
}

private[internal] trait SparkyFastAnalyzer

private[internal] final class SparkyFastSessionStateBuilder(
    session: SparkSession,
    parentState: Option[SessionState])
  extends SessionStateBuilder(session, parentState) {

  override protected def newBuilder: NewBuilder = new SparkyFastSessionStateBuilder(_, _)

  private def runWithConf[T](sqlConf: SQLConf)(thunk: => T): T =
    SQLConf.getExistingConfIfSet match {
      case Some(outer) if outer ne sqlConf => thunk
      case _ => SQLConf.withExistingConf(sqlConf) { thunk }
    }

  override protected def analyzer: Analyzer = {
    val base = super.analyzer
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
