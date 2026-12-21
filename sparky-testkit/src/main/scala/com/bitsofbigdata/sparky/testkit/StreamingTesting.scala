package com.bitsofbigdata.sparky.testkit

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.streaming.{DataStreamWriter, StreamingQuery, Trigger}

/** Structured Streaming helpers as plain functions. */
@com.bitsofbigdata.sparky.Experimental
object StreamingTesting {

  /**
   * Waits for a `StreamingQuery` to terminate and rethrows any exception it failed with.
   * Use with real jobs that build and start their own query (e.g. `awaitQuery(MyJob.start(...))`).
   */
  def awaitQuery(query: StreamingQuery): StreamingQuery = {
    query.awaitTermination()
    query.exception.foreach(e => throw e)
    query
  }

  /** Waits up to `timeoutMs` for `query` to terminate, failing loudly if it times out or fails. */
  def awaitQuery(query: StreamingQuery, timeoutMs: Long): StreamingQuery = {
    val finished = query.awaitTermination(timeoutMs)
    if (!finished) {
      try query.stop() finally ()
      throw new AssertionError(s"streaming query '${query.name}' did not terminate within $timeoutMs ms")
    }
    query.exception.foreach(e => throw e)
    query
  }

  /**
   * Runs a streaming query with `Trigger.AvailableNow` until all available data is processed and
   * rethrows its failure. Running it again on the same checkpoint processes only new data. Use a
   * fresh checkpoint per test ([[TestPaths.newPath]]): its state partitioning is frozen in it.
   *
   * {{{
   *   runAvailableNow(spark.readStream.format("delta").load(src), checkpoint)(_.format("delta").option("path", out))
   * }}}
   */
  def runAvailableNow(df: DataFrame, checkpoint: String = TestPaths.newPath("checkpoint"))(
      sink: DataStreamWriter[Row] => DataStreamWriter[Row]): StreamingQuery =
    awaitQuery(sink(df.writeStream.option("checkpointLocation", checkpoint).trigger(Trigger.AvailableNow())).start())
}
