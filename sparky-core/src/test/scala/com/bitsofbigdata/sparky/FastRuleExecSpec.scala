package org.apache.spark.sql {

  /** Package-private bridge for [[com.bitsofbigdata.sparky.FastRuleExecSpec]]. */
  object FastRuleExecSessionBridge {
    def cloneSession(session: SparkSession): SparkSession =
      org.apache.spark.sql.sparky.SparkSessionCompat.cloneSession(session)
  }
}

package org.apache.spark.sql.catalyst.rules {

  import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
  import org.apache.spark.sql.internal.SQLConf

  /** Package-private bridge to invoke [[SparkyFastRuleExec]] directly in unit tests. */
  object FastRuleExecTestBridge {
    def executeFast(
        batches: Seq[RuleExecutor[LogicalPlan]#Batch],
        execName: String,
        plan: LogicalPlan,
        sqlConf: SQLConf): LogicalPlan =
      SparkyFastRuleExec.execute(batches, execName, plan, sqlConf)
  }
}

package com.bitsofbigdata.sparky {

  import org.apache.spark.sql.{FastRuleExecSessionBridge, SparkSession}
  import org.apache.spark.sql.catalyst.expressions.{Alias, Literal}
  import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, OneRowRelation, Project}
  import org.apache.spark.sql.catalyst.rules.{FastRuleExecTestBridge, Rule, RuleExecutor}
  import org.apache.spark.sql.expressions.Window
  import org.apache.spark.sql.functions._
  import org.apache.spark.sql.internal.{SQLConf, SparkyFastSessionStateInstaller}
  import org.scalatest.funsuite.AnyFunSuite

  /**
   * Unit tests for `SparkyFastRuleExec` and `SparkyFastSessionState` (`fast-rule-exec` group in
   * `patchedEngine`). Runs in an isolated JVM (`build.sbt`) so it can verify both opt-out via
   * `.without("fast-rule-exec")` and full activation in `patchedEngine()`.
   */
  class FastRuleExecSpec extends AnyFunSuite {

    private def metricRuns(): Long =
      RuleExecutor.getCurrentMetrics().numRuns

    test("fast-rule-exec is wired into planRewrites and patchedEngine and can be opted out") {
      assert(!SparkyProfiles.stock().groupNames.contains("fast-rule-exec"))
      assert(!SparkyProfiles.singleNodeConfig().groupNames.contains("fast-rule-exec"))
      assert(SparkyProfiles.planRewrites().groupNames.contains("fast-rule-exec"))
      assert(SparkyProfiles.planRewrites().settings(SparkyConf.FastRuleExecEnabled) == "true")
      assert(SparkyProfiles.patchedEngine().groupNames.contains("fast-rule-exec"))
      assert(SparkyProfiles.patchedEngine().settings(SparkyConf.FastRuleExecEnabled) == "true")

      val without = SparkyProfiles.planRewrites().without("fast-rule-exec")
      assert(!without.groupNames.contains("fast-rule-exec"))
      assert(!without.settings.contains(SparkyConf.FastRuleExecEnabled))
    }

    test("SparkyFastRuleExec handles FixedPoint convergence, errorOnExceed, and validation fallback") {
      def incrementUntil(target: Int): Rule[LogicalPlan] = new Rule[LogicalPlan] {
        override val ruleName: String = s"IncrementUntil($target)"
        override def apply(plan: LogicalPlan): LogicalPlan = plan match {
          case Project(Seq(a @ Alias(Literal(v: Int, _), name)), child) if v < target =>
            Project(Seq(Alias(Literal(v + 1), name)(exprId = a.exprId)), child)
          case other => other
        }
      }

      def startPlan(initial: Int): LogicalPlan =
        Project(Seq(Alias(Literal(initial), "x")()), OneRowRelation())

      val conf = new SQLConf
      conf.setConf(SQLConf.PLAN_CHANGE_VALIDATION, false)
      org.apache.spark.sql.sparky.SparkSessionCompat.setLightweightPlanChangeValidation(conf, false)

      // 1. FixedPoint convergence: 0 -> 1 -> 2 -> 3 -> 3 (converges in 4 iterations < max 10)
      object ConvergingExec extends RuleExecutor[LogicalPlan] {
        override protected def batches: Seq[Batch] =
          Seq(Batch("inc", FixedPoint(10, errorOnExceed = true), incrementUntil(3)))
        def publicBatches: Seq[Batch] = batches
      }
      val initialPlan = startPlan(0)
      val converged = FastRuleExecTestBridge.executeFast(ConvergingExec.publicBatches, "TestExec", initialPlan, conf)
      assert(converged.fastEquals(ConvergingExec.execute(initialPlan)))
      assert(converged.asInstanceOf[Project].projectList.head.asInstanceOf[Alias].child == Literal(3))

      // 2. errorOnExceed = true throws when maxIterations is exceeded
      object ExceedingErrorExec extends RuleExecutor[LogicalPlan] {
        override protected def batches: Seq[Batch] =
          Seq(Batch("inc-boom", FixedPoint(3, errorOnExceed = true, maxIterationsSetting = "test.max.iters"), incrementUntil(10)))
        def publicBatches: Seq[Batch] = batches
      }
      val err = intercept[RuntimeException] {
        FastRuleExecTestBridge.executeFast(ExceedingErrorExec.publicBatches, "TestExec", startPlan(0), conf)
      }
      assert(err.getMessage.contains("Max iterations (3)"))
      assert(err.getMessage.contains("inc-boom"))
      assert(err.getMessage.contains("test.max.iters"))

      // 3. errorOnExceed = false stops cleanly after maxIterations
      object ExceedingSilentExec extends RuleExecutor[LogicalPlan] {
        override protected def batches: Seq[Batch] =
          Seq(Batch("inc-cap", FixedPoint(3, errorOnExceed = false), incrementUntil(10)))
        def publicBatches: Seq[Batch] = batches
      }
      val capped = FastRuleExecTestBridge.executeFast(ExceedingSilentExec.publicBatches, "TestExec", startPlan(0), conf)
      assert(capped.asInstanceOf[Project].projectList.head.asInstanceOf[Alias].child == Literal(3))

      // 4. Once strategy runs exactly once and never throws on maxIterations=1
      object OnceExec extends RuleExecutor[LogicalPlan] {
        override protected def batches: Seq[Batch] =
          Seq(Batch("once-inc", Once, incrementUntil(10)))
        def publicBatches: Seq[Batch] = batches
      }
      val oncePlan = FastRuleExecTestBridge.executeFast(OnceExec.publicBatches, "TestExec", startPlan(0), conf)
      assert(oncePlan.asInstanceOf[Project].projectList.head.asInstanceOf[Alias].child == Literal(1))

      // 5. Fallback (returns null) when full or lightweight plan validation is enabled
      val fullValConf = new SQLConf
      fullValConf.setConf(SQLConf.PLAN_CHANGE_VALIDATION, true)
      org.apache.spark.sql.sparky.SparkSessionCompat.setLightweightPlanChangeValidation(fullValConf, false)
      assert(FastRuleExecTestBridge.executeFast(ConvergingExec.publicBatches, "TestExec", startPlan(0), fullValConf) == null)

      if (org.apache.spark.sql.sparky.SparkSessionCompat.hasLightweightPlanChangeValidation) {
        val lightValConf = new SQLConf
        lightValConf.setConf(SQLConf.PLAN_CHANGE_VALIDATION, false)
        org.apache.spark.sql.sparky.SparkSessionCompat.setLightweightPlanChangeValidation(lightValConf, true)
        assert(FastRuleExecTestBridge.executeFast(ConvergingExec.publicBatches, "TestExec", startPlan(0), lightValConf) == null)
      }

      // 6. Fallback (returns null) when planChangeLog.level is raised above TRACE
      val logConf = new SQLConf
      logConf.setConf(SQLConf.PLAN_CHANGE_VALIDATION, false)
      org.apache.spark.sql.sparky.SparkSessionCompat.setLightweightPlanChangeValidation(logConf, false)
      logConf.setConfString("spark.sql.planChangeLog.level", "WARN")
      assert(FastRuleExecTestBridge.executeFast(ConvergingExec.publicBatches, "TestExec", startPlan(0), logConf) == null)
    }

    test("stays inert when disabled via .without(\"fast-rule-exec\")") {
      val s = SparkySession.builder()
        .profile(SparkyProfiles.patchedEngine().without("fast-rule-exec"))
        .appName("fast-rule-exec-disabled")
        .getOrCreate()
      try {
        import s.implicits._
        assert(!SparkyFastSessionStateInstaller.isInstalled(s))

        val before = metricRuns()
        val rows = Seq((1, 10), (2, 20), (1, 30)).toDF("k", "v")
          .filter(col("v") > 10)
          .groupBy("k").agg(sum("v").alias("total"))
          .orderBy("k")
          .collect()
          .map(r => (r.getInt(0), r.getLong(1))).toSeq
        val after = metricRuns()

        assert(rows == Seq((1, 30L), (2, 20L)))
        assert(after > before, s"stock RuleExecutor should record metrics when fast-rule-exec is disabled ($before -> $after)")
      } finally {
        s.stop()
      }
    }

    test("produces identical analyzed/optimized plans to stock Spark, falls back on validation, and works across newSession/cloneSession") {
      val s = SparkySession.builder()
        .profile(SparkyProfiles.patchedEngine())
        .appName("fast-rule-exec-enabled")
        .getOrCreate()
      try {
        import s.implicits._
        assert(SparkyFastSessionStateInstaller.isInstalled(s))

        def buildComplexQuery(session: SparkSession) = {
          val left = Seq((1, "a", 10), (2, "b", 20), (1, "a", 30), (3, "c", 5)).toDF("id", "grp", "v")
          val right = Seq((1, "north"), (2, "south"), (4, "east")).toDF("id", "region")
          val w = Window.partitionBy("grp").orderBy(col("v").desc)
          left
            .filter(col("v") >= 10)
            .withColumn("rn", row_number().over(w))
            .join(right, Seq("id"), "left_outer")
            .groupBy("grp", "region")
            .agg(sum(col("v") + lit(1)).alias("sum_v"), max("rn").alias("max_rn"))
            .orderBy("grp")
        }

        // 1. Compare analyzed & optimized plans and results: fast vs stock (runtime toggle off)
        val beforeFast = metricRuns()
        val fastDf = buildComplexQuery(s)
        val fastAnalyzed = fastDf.queryExecution.analyzed
        val fastOptimized = fastDf.queryExecution.optimizedPlan
        val fastRows = fastDf.collect().map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getInt(3))).toSeq
        val afterFast = metricRuns()

        // Fast loop skips RuleExecutor.queryExecutionMeter updates for Analyzer & Optimizer.
        assert(afterFast == beforeFast,
          s"expected fast RuleExecutor to skip QueryExecutionMetering updates (before=$beforeFast, after=$afterFast)")

        s.conf.set(SparkyConf.FastRuleExecEnabled, "false")
        val (stockAnalyzed, stockOptimized, stockRows, stockMetricDelta) = try {
          val m0 = metricRuns()
          val stockDf = buildComplexQuery(s)
          val a = stockDf.queryExecution.analyzed
          val o = stockDf.queryExecution.optimizedPlan
          val r = stockDf.collect().map(row => (row.getString(0), row.getString(1), row.getLong(2), row.getInt(3))).toSeq
          (a, o, r, metricRuns() - m0)
        } finally {
          s.conf.set(SparkyConf.FastRuleExecEnabled, "true")
        }

        assert(stockMetricDelta > 0, "disabling fastRuleExec at runtime should fall back to stock RuleExecutor")
        assert(fastAnalyzed.sameResult(stockAnalyzed), s"analyzed plans differed:\nFAST:\n$fastAnalyzed\nSTOCK:\n$stockAnalyzed")
        assert(fastOptimized.sameResult(stockOptimized), s"optimized plans differed:\nFAST:\n$fastOptimized\nSTOCK:\n$stockOptimized")
        assert(fastRows == stockRows)
        assert(fastRows == Seq(("a", "north", 42L, 2), ("b", "south", 21L, 1)))

        // 2. Fallback when spark.sql.planChangeValidation=true
        s.conf.set("spark.sql.planChangeValidation", "true")
        val valDelta = try {
          val m0 = metricRuns()
          val df = Seq((1, 2), (3, 4)).toDF("a", "b").filter(col("a") > 0).select((col("a") + col("b")).alias("s"))
          assert(df.collect().map(_.getInt(0)).toSeq == Seq(3, 7))
          metricRuns() - m0
        } finally {
          s.conf.set("spark.sql.planChangeValidation", "false")
        }
        assert(valDelta > 0, "enabling spark.sql.planChangeValidation=true must fall back to stock RuleExecutor")

        // 3. cloneSession() inherits SparkyFastSessionState automatically
        val cloned = FastRuleExecSessionBridge.cloneSession(s)
        assert(SparkyFastSessionStateInstaller.isInstalled(cloned))
        val clonedBefore = metricRuns()
        val clonedRows = cloned.range(5).filter(col("id") % 2 === 0).select((col("id") * 10).alias("x")).collect().map(_.getLong(0)).toSeq
        val clonedAfter = metricRuns()
        assert(clonedRows == Seq(0L, 20L, 40L))
        assert(clonedAfter == clonedBefore, s"cloneSession should keep fast-rule-exec active ($clonedBefore -> $clonedAfter)")

        // 4. newSession() works cleanly and produces identical results
        val fresh = s.newSession()
        val freshRows = fresh.range(5).filter(col("id") % 2 === 0).select((col("id") * 10).alias("x")).collect().map(_.getLong(0)).toSeq
        assert(freshRows == Seq(0L, 20L, 40L))
        assert(SparkyFastSessionStateInstaller.isInstalled(fresh))
        val freshBefore = metricRuns()
        fresh.range(5).filter(col("id") % 2 === 0).collect()
        assert(metricRuns() == freshBefore, "newSession() should run fast-rule-exec")

        // 5. what was set before the first query stays, and sessions stay separate
        val mine = s.newSession()
        val other = s.newSession()
        val conf = mine.conf // the caller may keep the settings object
        conf.set("my.early", "1")
        mine.udf.register("plus1", (i: Int) => i + 1)
        mine.range(3).createOrReplaceTempView("v")
        mine.sql("create database if not exists d1")
        mine.sql("use d1")
        assert(mine.sql("select sum(plus1(cast(id as int))) from v").head().getLong(0) == 6)
        assert(SparkyFastSessionStateInstaller.isInstalled(mine))
        conf.set("spark.sql.session.timeZone", "Asia/Tokyo")
        assert(mine.sql("select current_timezone(), current_database()").head().toSeq == Seq("Asia/Tokyo", "d1"))
        assert(mine.conf.get("my.early") == "1" && mine.sql("set my.early").head().getString(1) == "1")
        assert(other.sql("select current_database()").head().getString(0) == "default")
        assert(other.conf.getOption("my.early").isEmpty && !other.catalog.tableExists("v"))
        intercept[org.apache.spark.sql.AnalysisException](other.sql("select plus1(1)").collect())
        val freshClone = FastRuleExecSessionBridge.cloneSession(mine)
        assert(freshClone.sql("select sum(plus1(cast(id as int))) from v").head().getLong(0) == 6)
        freshClone.conf.set("my.early", "2")
        assert(mine.conf.get("my.early") == "1")

        // 6. switched off before its first query, a session keeps Spark's own state
        val off = s.newSession()
        off.conf.set(SparkyConf.FastRuleExecEnabled, "false")
        assert(off.range(3).count() == 3 && !SparkyFastSessionStateInstaller.isInstalled(off))
      } finally {
        s.stop()
      }
    }
  }
}
