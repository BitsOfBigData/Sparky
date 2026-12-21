package com.bitsofbigdata.sparky.testkit.junit;

import static com.bitsofbigdata.sparky.testkit.junit.SparkyAssertions.*;
import static com.bitsofbigdata.sparky.testkit.junit.SparkyDelta.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;

import com.bitsofbigdata.sparky.testkit.ScopedKafka;
import com.bitsofbigdata.sparky.testkit.SparkyTestScope;
import com.bitsofbigdata.sparky.testkit.TestStorage;
import org.junit.jupiter.api.condition.EnabledIf;
import com.bitsofbigdata.sparky.testkit.SparkyPaths;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/**
 * Verifies the A -> B -> C JUnit onboarding flow: {@link SparkyTest} annotation with injected
 * {@link SparkSession}, {@link ScopedKafka}, and {@link SparkyPaths}.
 */
@SparkyTest
class SparkyAnnotationJUnitTest {

    static boolean hasDocker() {
        return TestStorage.dockerAvailable();
    }

    @Test
    @EnabledIf("hasDocker")
    void injectsSessionKafkaAndPaths(SparkSession spark, ScopedKafka kafka, SparkyPaths paths) {
        String table = paths.newPath("orders");
        String topic = kafka.createTopic("orders-in");
        assertTrue(table.contains("injectsSessionKafkaAndPaths-orders"));

        kafka.send(topic, "c1", "{\"customer\":\"c1\",\"amount\":120}");
        kafka.send(topic, "c1", "{\"customer\":\"c1\",\"amount\":80}");
        assertEquals(2, kafka.readStrings(topic).size());

        Dataset<Row> orders = spark.sql("SELECT * FROM VALUES ('c1', 120), ('c1', 80) AS t(customer, amount)");
        writeDeltaAt(orders, table);
        appendDelta(spark.sql("SELECT * FROM VALUES ('c2', 50) AS t(customer, amount)"), table);

        Dataset<Row> totals = assertSingleStage(spark, () ->
                readDelta(spark, table).groupBy("customer").sum("amount"));
        assertRows(totals, RowFactory.create("c1", 200L), RowFactory.create("c2", 50L));
        assertCount(totals, 2);
        assertEmpty(totals.where("customer = 'none'"));
    }

    @Test
    void javaCollectionsNormalizeInAssertRows(SparkSession spark) {
        Dataset<Row> df = spark.sql("SELECT array(1, 2) AS nums, map('a', 10, 'b', 20) AS scores");
        assertRows(df, RowFactory.create(List.of(1, 2), Map.of("b", 20, "a", 10)));
    }

    @Test
    void withConfRestoresRuntimeSettings(SparkSession spark, SparkyTestScope scope) {
        assertSame(spark, scope.spark());
        assertEquals(scope.id(), spark.catalog().currentDatabase());
        String before = spark.conf().get("spark.sql.session.timeZone");
        String inside = SparkyIsolation.withConf(spark, Map.of("spark.sql.session.timeZone", "Europe/Warsaw"),
                () -> spark.conf().get("spark.sql.session.timeZone"));
        assertEquals("Europe/Warsaw", inside);
        assertEquals(before, spark.conf().get("spark.sql.session.timeZone"));
    }

    @Nested
    @EnabledIf("com.bitsofbigdata.sparky.testkit.junit.SparkyAnnotationJUnitTest#hasDocker")
    class BeforeEachInjection {
        private String expectedBootstrap;
        private String seedTable;
        private String topic;

        @BeforeEach
        void setup(SparkSession spark, ScopedKafka kafka, SparkyPaths paths) {
            expectedBootstrap = kafka.bootstrapServers();
            topic = kafka.createTopic("orders-in");
            kafka.send(topic, "seed", "from-before-each");
            seedTable = writeDeltaAt(spark.sql("SELECT 1 AS id, 'seed' AS v"), paths.newPath("seed"));
        }

        @Test
        void testReceivesSamePerTestResourcesAsBeforeEach(SparkSession spark, ScopedKafka kafka, SparkyPaths paths) {
            assertEquals(expectedBootstrap, kafka.bootstrapServers());
            assertEquals(List.of("from-before-each"), kafka.readStrings(topic));
            assertRows(readDelta(spark, seedTable), RowFactory.create(1, "seed"));
            assertNotEquals(seedTable, paths.newPath("seed"));
        }
    }
}
