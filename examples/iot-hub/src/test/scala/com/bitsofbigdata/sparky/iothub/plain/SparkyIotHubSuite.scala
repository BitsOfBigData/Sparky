package com.bitsofbigdata.sparky.iothub
package plain

import com.bitsofbigdata.sparky.SparkySession
import org.apache.spark.sql.SparkSession

/** Same fixture, same Docker broker and Delta settings. Only the builder changes. */
trait SparkyIotHubSuite extends OriginalIotHubSuite {
  override lazy val spark: SparkSession = SparkyIotHubSuite.session.newSession()
}

object SparkyIotHubSuite {
  lazy val session: SparkSession =
    SparkySession.builder()
      .master("local[*]")
      .appName("iot-hub-tests")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
}
