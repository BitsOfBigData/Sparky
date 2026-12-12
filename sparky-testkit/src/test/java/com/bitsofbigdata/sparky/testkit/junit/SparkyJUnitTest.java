package com.bitsofbigdata.sparky.testkit.junit;

import static com.bitsofbigdata.sparky.testkit.junit.SparkyAssertions.*;
import static org.junit.jupiter.api.Assertions.*;

import com.bitsofbigdata.sparky.JobCounts;
import com.bitsofbigdata.sparky.SparkyComponents;
import com.bitsofbigdata.sparky.SparkyExtensions;
import com.bitsofbigdata.sparky.SparkyProfiles;
import com.bitsofbigdata.sparky.testkit.SparkyTestSession;
import com.bitsofbigdata.sparky.testkit.TestPaths;
import io.delta.tables.DeltaTable;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.ExtendWith;
import org.opentest4j.AssertionFailedError;

/**
 * The Java side of the testkit: a session from {@code SparkyTestSession}, static assertions and Delta
 * helpers, and the opt-in {@link SparkyIsolation} extension. Tests run in order; later ones check
 * what earlier ones left.
 */
@ExtendWith(SparkyIsolation.class)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class SparkyJUnitTest {

    static final SparkSession spark = SparkyTestSession.getOrCreate();

    @Test
    @Order(1)
    void sessionRunsDefaultProfile() {
        assertEquals(SparkyProfiles.planRewrites(SparkyComponents.DELTA_LAKE), SparkyTestSession.profile().get());
        assertTrue(SparkyExtensions.isInstalled(spark));
        assertEquals("UTC", spark.conf().get("spark.sql.session.timeZone"));
    }

    @Test
    @Order(2)
    void testChangesSettingsAndCreatesCatalogObjects() {
        spark.conf().set("spark.sql.shuffle.partitions", "7");
        spark.conf().set("spark.sparky.testkit.custom", "x");
        spark.range(3).createOrReplaceTempView("leaked_view");
        spark.range(3).write().saveAsTable("leaked_table");
        spark.sql("CREATE DATABASE leaked_db");
    }

    @Test
    @Order(3)
    void andTheIsolationExtensionUndidIt() {
        assertEquals("1", spark.conf().get("spark.sql.shuffle.partitions"));
        assertFalse(spark.conf().getOption("spark.sparky.testkit.custom").isDefined());
        assertFalse(spark.catalog().tableExists("leaked_view"));
        assertFalse(spark.catalog().tableExists("leaked_table"));
        assertFalse(spark.catalog().databaseExists("leaked_db"));
    }

    @Test
    @Order(4)
    void freshPaths() {
        assertNotEquals(TestPaths.newPath("a"), TestPaths.newPath("a"));
        assertNotEquals(TestPaths.newTableName(), TestPaths.newTableName());
    }

    @Test
    @Order(5)
    void dataFrameAssertions() {
        Dataset<Row> a = spark.sql("SELECT * FROM VALUES (1, 'a'), (2, 'b'), (2, 'b') AS t(id, v)");
        Dataset<Row> b = spark.sql("SELECT * FROM VALUES (2, 'b'), (1, 'a'), (2, 'b') AS t(id, v)");
        assertDataFrameEquals(a, b);
        assertRows(a, RowFactory.create(2, "b"), RowFactory.create(1, "a"), RowFactory.create(2, "b"));
        assertSchema(a, "id INT, v STRING");
        assertRowsInOrder(a.orderBy("id"), RowFactory.create(1, "a"), RowFactory.create(2, "b"), RowFactory.create(2, "b"));

        String msg = assertThrows(AssertionFailedError.class,
                () -> assertRows(a, RowFactory.create(1, "a"), RowFactory.create(2, "b"), RowFactory.create(3, "c"))).getMessage();
        assertTrue(msg.contains("missing (expected, not in actual): 1"), msg);
        assertTrue(msg.contains("[3, \"c\"]"), msg);
        assertThrows(AssertionFailedError.class, () -> assertSchema(a, "id BIGINT, v STRING"));
    }

    @Test
    @Order(6)
    void jobAssertions() {
        Dataset<Row> df = spark.sql("SELECT * FROM VALUES (1, 'a'), (2, 'b'), (1, 'c') AS t(k, v)");
        long groups = assertSingleStage(spark, () -> df.groupBy("k").count().count());
        assertEquals(2, groups);
        assertMaxJobs(spark, 1, () -> df.count());
        JobCounts counts = jobCounts(spark, () -> df.repartition(3).count());
        assertEquals(1, counts.multiStageJobs());
        assertThrows(AssertionFailedError.class, () -> assertSingleStage(spark, () -> df.repartition(3).count()));
    }

    @Test
    @Order(7)
    void deltaHelpers() throws Exception {
        String path = SparkyDelta.writeDelta(spark.sql("SELECT * FROM VALUES ('a', 1), ('b', 1) AS t(k, v)"));
        DeltaTable.forPath(spark, path).as("t")
                .merge(spark.sql("SELECT * FROM VALUES ('b', 2), ('c', 1) AS s(k, v)").as("s"), "t.k = s.k")
                .whenMatched().updateAll().whenNotMatched().insertAll().execute();
        assertRows(SparkyDelta.readDelta(spark, path),
                RowFactory.create("a", 1), RowFactory.create("b", 2), RowFactory.create("c", 1));
        assertEquals(1, SparkyDelta.deltaVersion(spark, path));
        assertEquals(java.util.List.of("WRITE", "MERGE"), SparkyDelta.deltaOperations(spark, path));
        assertEquals("1", SparkyDelta.lastOperationMetrics(spark, path).get("numTargetRowsUpdated"));

        String target = SparkyDelta.emptyDeltaTable(spark, "k STRING, v INT");
        String checkpoint = TestPaths.newPath("checkpoint");
        SparkyStreaming.runAvailableNow(spark.readStream().format("delta").load(path), checkpoint,
                w -> w.format("delta").option("path", target));
        assertEquals(3, SparkyDelta.readDelta(spark, target).count());
    }
}
