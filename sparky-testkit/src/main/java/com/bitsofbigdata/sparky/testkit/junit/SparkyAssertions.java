package com.bitsofbigdata.sparky.testkit.junit;

import java.util.Arrays;
import java.util.List;

import com.bitsofbigdata.sparky.JobCounts;
import com.bitsofbigdata.sparky.JobStats;
import com.bitsofbigdata.sparky.testkit.DataFrameDiff;
import com.bitsofbigdata.sparky.testkit.JobAssertions;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.function.ThrowingSupplier;
import scala.Option;
import com.bitsofbigdata.sparky.internal.JavaCompat;

/**
 * Assertions for JUnit tests (static methods, use any of them), the same as the Scala
 * {@code DataFrameAssertions} and {@code JobAssertions}; they work on any session. Rows are compared as multisets unless an ordered variant is used; values
 * are normalized first (arrays/binary as sequences, decimals by value, NaN equal to NaN, maps
 * order-independent). Job assertions hold from profile {@code planRewrites} on and are skipped
 * on {@code singleNodeConfig} and stock, so the same test runs on every profile.
 */
@com.bitsofbigdata.sparky.Experimental
public final class SparkyAssertions {

    private SparkyAssertions() {
    }

    /** Same schema (names and types, nullability ignored) and same rows in any order. */
    public static void assertDataFrameEquals(Dataset<Row> actual, Dataset<Row> expected) {
        assertDataFrameEquals(actual, expected, true, false);
    }

    public static void assertDataFrameEquals(Dataset<Row> actual, Dataset<Row> expected, boolean ignoreOrder, boolean checkNullability) {
        failIf(DataFrameDiff.dataFrames(actual, expected, ignoreOrder, checkNullability));
    }

    /** {@code df} contains exactly {@code expected}, in any order. */
    public static void assertRows(Dataset<Row> df, Row... expected) {
        assertRows(df, true, Arrays.asList(expected));
    }

    /** {@code df} contains exactly {@code expected}, in this order. */
    public static void assertRowsInOrder(Dataset<Row> df, Row... expected) {
        assertRows(df, false, Arrays.asList(expected));
    }

    /** {@code df} contains no rows. */
    public static void assertEmpty(Dataset<Row> df) {
        assertRows(df, true, List.of());
    }

    /** {@code df} contains exactly {@code expected} rows. */
    public static void assertCount(Dataset<Row> df, long expected) {
        long actual = df.count();
        if (actual != expected) {
            Assertions.fail("expected " + expected + " row(s), got " + actual + " (schema " + df.schema().toDDL() + ")");
        }
    }

    public static void assertRows(Dataset<Row> df, boolean ignoreOrder, List<Row> expected) {
        failIf(DataFrameDiff.rows(seq(df.collectAsList()), seq(expected), ignoreOrder, df.schema()));
    }

    /** {@code df}'s schema equals the DDL (e.g. {@code "id INT, name STRING"}), nullability ignored. */
    public static void assertSchema(Dataset<Row> df, String ddl) {
        assertSchema(df, ddl, false);
    }

    public static void assertSchema(Dataset<Row> df, String ddl, boolean checkNullability) {
        failIf(DataFrameDiff.schemas(df.schema(), StructType.fromDDL(ddl), checkNullability));
    }

    /** Scheduler work (jobs, stages, tasks) that {@code body} causes. */
    public static JobCounts jobCounts(SparkSession spark, Executable body) {
        return measure(spark, () -> {
            body.execute();
            return null;
        }).counts;
    }

    /** {@code body} must not run any job with a shuffle stage left (every job one stage); returns its result. */
    public static <T> T assertSingleStage(SparkSession spark, ThrowingSupplier<T> body) {
        Measured<T> m = measure(spark, body);
        if (JobAssertions.rewritesPlans(spark) && m.counts.multiStageJobs() != 0)
            Assertions.fail("expected every job to run as one stage, got " + m.counts);
        return m.result;
    }

    public static void assertSingleStage(SparkSession spark, Executable body) {
        assertSingleStage(spark, asSupplier(body));
    }

    /** {@code body} must run at most {@code max} Spark jobs; returns its result. */
    public static <T> T assertMaxJobs(SparkSession spark, int max, ThrowingSupplier<T> body) {
        Measured<T> m = measure(spark, body);
        if (JobAssertions.rewritesPlans(spark) && m.counts.jobs() > max)
            Assertions.fail("expected at most " + max + " jobs, got " + m.counts);
        return m.result;
    }

    public static void assertMaxJobs(SparkSession spark, int max, Executable body) {
        assertMaxJobs(spark, max, asSupplier(body));
    }

    private static final class Measured<T> {
        final T result;
        final JobCounts counts;

        Measured(T result, JobCounts counts) {
            this.result = result;
            this.counts = counts;
        }
    }

    private static <T> Measured<T> measure(SparkSession spark, ThrowingSupplier<T> body) {
        JobStats stats = JobStats.of(spark.sparkContext());
        scala.Tuple2<T, JobCounts> measured = stats.measure(() -> {
            try {
                return body.get();
            } catch (Throwable t) {
                throw sneaky(t);
            }
        });
        return new Measured<>(measured._1(), measured._2());
    }

    private static ThrowingSupplier<Object> asSupplier(Executable body) {
        return () -> {
            body.execute();
            return null;
        };
    }

    private static void failIf(Option<String> failure) {
        if (failure.isDefined()) Assertions.fail(failure.get());
    }

    private static scala.collection.immutable.Seq<Row> seq(List<Row> rows) {
        return JavaCompat.toScalaSeq(rows);
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> RuntimeException sneaky(Throwable t) throws E {
        throw (E) t;
    }
}
