package org.apache.spark.sql.sparky

import org.apache.spark.SparkThrowable
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SQLContext, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.classic.{Dataset => ClassicDataset, SparkSession => ClassicSparkSession}
import org.apache.spark.sql.classic.ClassicConversions.castToImpl
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{StringType, StructType}

@com.bitsofbigdata.sparky.InternalApi
object SparkSessionCompat {
  type ClassicSession = ClassicSparkSession

  def asClassic(session: SparkSession): Option[ClassicSession] = session match {
    case c: ClassicSession => Some(c)
    case _ => None
  }

  def requireClassic(session: SparkSession): ClassicSession =
    session.asInstanceOf[ClassicSession]

  def datasetOfRows(session: SparkSession, plan: LogicalPlan): DataFrame =
    ClassicDataset.ofRows(requireClassic(session), plan)

  def internalCreateDataFrame(sqlContext: SQLContext, rdd: RDD[InternalRow], schema: StructType): DataFrame =
    sqlContext.internalCreateDataFrame(rdd, schema)

  def cloneSession(session: SparkSession): SparkSession =
    requireClassic(session).cloneSession()

  def errorCondition(st: SparkThrowable): String = st.getCondition

  def lightweightPlanChangeValidation(sqlConf: SQLConf): Boolean =
    sqlConf.getConf(SQLConf.LIGHTWEIGHT_PLAN_CHANGE_VALIDATION)

  def hasLightweightPlanChangeValidation: Boolean = true

  def setLightweightPlanChangeValidation(sqlConf: SQLConf, enabled: Boolean): Unit =
    sqlConf.setConf(SQLConf.LIGHTWEIGHT_PLAN_CHANGE_VALIDATION, enabled)

  def supportsBinaryEquality(st: StringType): Boolean = st.supportsBinaryEquality
}
