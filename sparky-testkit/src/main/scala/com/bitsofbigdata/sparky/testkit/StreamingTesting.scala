package com.bitsofbigdata.sparky.testkit

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.streaming.{DataStreamWriter, StreamingQuery, Trigger}

/** Structured Streaming helpers as plain functions. */
object StreamingTesting {

  /**
   * Runs a streaming query with `Trigger.AvailableNow` until all available data is processed and
   * rethrows its failure. Running it again on the same checkpoint processes only new data. Use a
   * fresh checkpoint per test ([[TestPaths.newPath]]): its state partitioning is frozen in it.
   *
   * {{{
   *   runAvailableNow(spark.readStream.format("delta").load(src), checkpoint)(_.format("delta").option("path", out))
   * }}}
   */
  def runAvailableNow(df: DataFrame, checkpoint: String)(
      sink: DataStreamWriter[Row] => DataStreamWriter[Row]): StreamingQuery = {
    val q = sink(df.writeStream.option("checkpointLocation", checkpoint).trigger(Trigger.AvailableNow())).start()
    q.awaitTermination()
    q.exception.foreach(e => throw e)
    q
  }
}
