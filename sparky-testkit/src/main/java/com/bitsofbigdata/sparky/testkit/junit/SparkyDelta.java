package com.bitsofbigdata.sparky.testkit.junit;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import com.bitsofbigdata.sparky.testkit.TestPaths;
import io.delta.tables.DeltaTable;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;

/**
 * Delta Lake helpers for Java tests (static methods, use any of them; needs delta-spark on the test
 * classpath), matching Scala's {@code DeltaTesting}. New tables go to a fresh path
 * ({@link TestPaths#newPath(String)}) unless an explicit path is given.
 */
@com.bitsofbigdata.sparky.Experimental
public final class SparkyDelta {

    private SparkyDelta() {
    }

    /** Writes {@code df} as a new Delta table at a fresh path and returns the path. */
    public static String writeDelta(Dataset<Row> df, String... partitionBy) {
        return writeDeltaAt(df, TestPaths.newPath("delta"), partitionBy);
    }

    /** Writes {@code df} as a new Delta table at {@code path} and returns {@code path}. */
    public static String writeDeltaAt(Dataset<Row> df, String path, String... partitionBy) {
        df.write().format("delta").partitionBy(partitionBy).save(path);
        return path;
    }

    /** Appends {@code df} to an existing Delta table at {@code path}. */
    public static void appendDelta(Dataset<Row> df, String path) {
        df.write().format("delta").mode("append").save(path);
    }

    /** Creates an empty Delta table with the given schema (DDL) at a fresh path and returns the path. */
    public static String emptyDeltaTable(SparkSession spark, String ddl, String... partitionBy) {
        return emptyDeltaTableAt(spark, ddl, TestPaths.newPath("delta"), partitionBy);
    }

    /** Creates an empty Delta table with the given schema (DDL) at {@code path} and returns {@code path}. */
    public static String emptyDeltaTableAt(SparkSession spark, String ddl, String path, String... partitionBy) {
        return writeDeltaAt(spark.createDataFrame(Collections.<Row>emptyList(), StructType.fromDDL(ddl)), path, partitionBy);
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
}
