package com.bitsofbigdata.sparky.testkit.junit;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import com.bitsofbigdata.sparky.testkit.TestPaths;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.CreateTableWriter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.StructType;

/**
 * Apache Iceberg helpers for Java tests (static methods; needs {@code iceberg-spark-runtime} on
 * the test classpath), matching Scala's {@code IcebergTesting}. New tables get a fresh table name
 * ({@link TestPaths#newTableName(String)}) unless an explicit name is given.
 */
public final class SparkyIceberg {

    private SparkyIceberg() {
    }

    /** Creates a new Iceberg table with a fresh name from {@code df} and returns the table name. */
    public static String writeIceberg(Dataset<Row> df, String... partitionBy) {
        return writeIcebergAs(df, TestPaths.newTableName("iceberg"), partitionBy);
    }

    /** Creates a new Iceberg table named {@code table} from {@code df} and returns {@code table}. */
    public static String writeIcebergAs(Dataset<Row> df, String table, String... partitionBy) {
        CreateTableWriter<Row> w = df.writeTo(table).using("iceberg");
        try {
            if (partitionBy != null && partitionBy.length > 0) {
                Column first = functions.col(partitionBy[0]);
                Column[] rest = Arrays.stream(partitionBy, 1, partitionBy.length)
                        .map(functions::col)
                        .toArray(Column[]::new);
                w.partitionedBy(first, rest).create();
            } else {
                w.create();
            }
        } catch (org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException e) {
            throw new IllegalStateException("Iceberg table already exists: " + table, e);
        }
        return table;
    }

    /** Appends {@code df} to an existing Iceberg table {@code table}. */
    public static void appendIceberg(Dataset<Row> df, String table) {
        try {
            df.writeTo(table).append();
        } catch (org.apache.spark.sql.catalyst.analysis.NoSuchTableException e) {
            throw new IllegalStateException("Iceberg table not found: " + table, e);
        }
    }

    /** Creates an empty Iceberg table with the given schema (DDL) and returns the table name. */
    public static String emptyIcebergTable(SparkSession spark, String ddl, String... partitionBy) {
        return emptyIcebergTableAs(spark, ddl, TestPaths.newTableName("iceberg"), partitionBy);
    }

    /** Creates an empty Iceberg table named {@code table} with the given schema (DDL). */
    public static String emptyIcebergTableAs(SparkSession spark, String ddl, String table, String... partitionBy) {
        return writeIcebergAs(spark.createDataFrame(Collections.<Row>emptyList(), StructType.fromDDL(ddl)), table, partitionBy);
    }

    public static Dataset<Row> readIceberg(SparkSession spark, String table) {
        return spark.read().table(table);
    }

    /** Snapshot IDs of {@code table}, oldest first. */
    public static List<Long> icebergSnapshots(SparkSession spark, String table) {
        spark.sql("REFRESH TABLE " + table);
        return spark.sql("SELECT snapshot_id FROM " + metadataTable(spark, table, "snapshots") + " ORDER BY committed_at")
                .collectAsList().stream().map(r -> r.getLong(0)).toList();
    }

    /** Operation names of {@code table}'s snapshots, oldest first (e.g. {@code append}, {@code overwrite}). */
    public static List<String> icebergOperations(SparkSession spark, String table) {
        spark.sql("REFRESH TABLE " + table);
        return spark.sql("SELECT operation FROM " + metadataTable(spark, table, "snapshots") + " ORDER BY committed_at")
                .collectAsList().stream().map(r -> r.getString(0)).toList();
    }

    /** Summary map of the latest snapshot (e.g. {@code added-records}, {@code total-records}). */
    public static Map<String, String> lastSnapshotSummary(SparkSession spark, String table) {
        spark.sql("REFRESH TABLE " + table);
        return spark.sql("SELECT summary FROM " + metadataTable(spark, table, "snapshots") + " ORDER BY committed_at DESC LIMIT 1")
                .head().getJavaMap(0);
    }

    private static String metadataTable(SparkSession spark, String table, String meta) {
        if (table.contains(".")) return table + "." + meta;
        return spark.catalog().currentDatabase() + "." + table + "." + meta;
    }
}
