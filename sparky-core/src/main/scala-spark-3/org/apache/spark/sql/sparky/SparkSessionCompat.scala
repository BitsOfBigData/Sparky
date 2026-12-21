package org.apache.spark.sql.sparky

import org.apache.spark.SparkThrowable
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Dataset, SQLContext, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{StringType, StructType}

@com.bitsofbigdata.sparky.InternalApi
object SparkSessionCompat {
  type ClassicSession = SparkSession

  def asClassic(session: SparkSession): Option[ClassicSession] = Some(session)

  def requireClassic(session: SparkSession): ClassicSession = session

  def datasetOfRows(session: SparkSession, plan: LogicalPlan): DataFrame =
    Dataset.ofRows(session, plan)

  def internalCreateDataFrame(sqlContext: SQLContext, rdd: RDD[InternalRow], schema: StructType): DataFrame =
    sqlContext.internalCreateDataFrame(rdd, schema)

  def cloneSession(session: SparkSession): SparkSession =
    session.cloneSession()

  def errorCondition(st: SparkThrowable): String = st.getErrorClass

  def lightweightPlanChangeValidation(sqlConf: SQLConf): Boolean = false

  def hasLightweightPlanChangeValidation: Boolean = false

  def setLightweightPlanChangeValidation(sqlConf: SQLConf, enabled: Boolean): Unit = ()

  def supportsBinaryEquality(st: StringType): Boolean = true
}
