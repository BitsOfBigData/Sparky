package com.bitsofbigdata.sparky.testkit.junit;

import java.util.concurrent.TimeoutException;
import java.util.function.UnaryOperator;

import com.bitsofbigdata.sparky.testkit.TestPaths;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.streaming.DataStreamWriter;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.StreamingQueryException;
import org.apache.spark.sql.streaming.Trigger;

/**
 * Structured Streaming helpers for Java tests (no Delta dependency required), matching Scala's
 * {@code StreamingTesting}.
 */
@com.bitsofbigdata.sparky.Experimental
public final class SparkyStreaming {

    private SparkyStreaming() {
    }

    /**
     * Waits for {@code query} to finish and rethrows its failure if any. Ideal for real jobs that
     * build and start their own {@link StreamingQuery}.
     */
    public static StreamingQuery awaitQuery(StreamingQuery query) throws StreamingQueryException, TimeoutException {
        query.awaitTermination();
        if (query.exception().isDefined()) throw query.exception().get();
        return query;
    }

    /** Waits up to {@code timeoutMs} for {@code query} to finish, failing loudly on timeout or error. */
    public static StreamingQuery awaitQuery(StreamingQuery query, long timeoutMs) throws StreamingQueryException, TimeoutException {
        boolean finished = query.awaitTermination(timeoutMs);
        if (!finished) {
            query.stop();
            throw new AssertionError("streaming query '" + query.name() + "' did not terminate within " + timeoutMs + " ms");
        }
        if (query.exception().isDefined()) throw query.exception().get();
        return query;
    }

    /**
     * Runs a streaming query with {@code Trigger.AvailableNow} at a fresh checkpoint until all
     * available data is processed, failing with the query's error.
     */
    public static StreamingQuery runAvailableNow(Dataset<Row> df, UnaryOperator<DataStreamWriter<Row>> sink)
            throws StreamingQueryException, TimeoutException {
        return runAvailableNow(df, TestPaths.newPath("checkpoint"), sink);
    }

    /**
     * Runs a streaming query with {@code Trigger.AvailableNow} at {@code checkpoint} until all
     * available data is processed, failing with the query's error. Running again on the same
     * checkpoint processes only new data.
     */
    public static StreamingQuery runAvailableNow(Dataset<Row> df, String checkpoint, UnaryOperator<DataStreamWriter<Row>> sink)
            throws StreamingQueryException, TimeoutException {
        StreamingQuery q = sink.apply(df.writeStream().option("checkpointLocation", checkpoint).trigger(Trigger.AvailableNow())).start();
        return awaitQuery(q);
    }
}
