package com.bitsofbigdata.sparky.testkit.junit;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.function.UnaryOperator;

import com.bitsofbigdata.sparky.testkit.TestPaths;
import io.delta.tables.DeltaTable;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.DataStreamWriter;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.StreamingQueryException;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.StructType;

/**
 * Delta and streaming helpers for Java tests (static methods, use any of them; needs delta-spark on
 * the test classpath), the same as the Scala {@code DeltaTesting} and {@code StreamingTesting}. New
 * tables go to a fresh path ({@link TestPaths#newPath(String)}) that is never reused, so Delta's log
 * cache cannot leak state between tests.
 */
public final class SparkyDelta {

    private SparkyDelta() {
    }

    /** Writes {@code df} as a new Delta table at a fresh path and returns the path. */
    public static String writeDelta(Dataset<Row> df, String... partitionBy) {
        String path = TestPaths.newPath("delta");
        df.write().format("delta").partitionBy(partitionBy).save(path);
        return path;
    }

    /** Creates an empty Delta table with the given schema (DDL) at a fresh path and returns the path. */
    public static String emptyDeltaTable(SparkSession spark, String ddl) {
        return writeDelta(spark.createDataFrame(Collections.<Row>emptyList(), StructType.fromDDL(ddl)));
    }

    public static Dataset<Row> readDelta(SparkSession spark, String path) {
        return spark.read().format("delta").load(path);
    }

    /** The table's latest version. */
    public static long deltaVersion(SparkSession spark, String path) {
        return DeltaTable.forPath(spark, path).history(1).select("version").head().getLong(0);
    }

    /** Operation names of the table history, oldest first (e.g. {@code WRITE}, {@code MERGE}). */
    public static List<String> deltaOperations(SparkSession spark, String path) {
        return DeltaTable.forPath(spark, path).history().orderBy("version").select("operation")
                .collectAsList().stream().map(r -> r.getString(0)).toList();
    }

    /** {@code operationMetrics} of the latest commit (e.g. {@code numTargetRowsUpdated}). */
    public static Map<String, String> lastOperationMetrics(SparkSession spark, String path) {
        return DeltaTable.forPath(spark, path).history(1).select("operationMetrics").head().getJavaMap(0);
    }

    /**
     * Runs a streaming query with {@code Trigger.AvailableNow} until all available data is processed,
     * failing with the query's error. Running it again on the same checkpoint processes only new data.
     */
    public static StreamingQuery runAvailableNow(Dataset<Row> df, String checkpoint, UnaryOperator<DataStreamWriter<Row>> sink)
            throws StreamingQueryException, TimeoutException {
        StreamingQuery q = sink.apply(df.writeStream().option("checkpointLocation", checkpoint).trigger(Trigger.AvailableNow())).start();
        q.awaitTermination();
        if (q.exception().isDefined()) throw q.exception().get();
        return q;
    }
}
