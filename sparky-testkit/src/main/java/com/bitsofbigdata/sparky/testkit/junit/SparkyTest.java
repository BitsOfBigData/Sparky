package com.bitsofbigdata.sparky.testkit.junit;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import com.bitsofbigdata.sparky.ProfileLevel;
import com.bitsofbigdata.sparky.SparkyComponents;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Zero-boilerplate JUnit 5/6 setup for Sparky tests. Annotate your test class and declare the
 * resources each test needs as method parameters ({@code SparkSession}, {@code KafkaBroker},
 * {@code SparkyPaths}):
 *
 * <pre>{@code
 * @SparkyTest(profile = ProfileLevel.PATCHED_ENGINE, parallel = true)
 * class OrderPipelineTest {
 *     @Test
 *     void aggregatesOrders(SparkSession spark, KafkaBroker kafka, SparkyPaths paths) {
 *         String table = paths.newPath("orders");
 *         kafka.send("orders-in", "c1", "{\"customer\":\"c1\",\"amount\":120}");
 *         OrderPipeline.run(spark, kafka.bootstrapServers(), table, paths.newPath("chk"));
 *         SparkyAssertions.assertRows(SparkyDelta.readDelta(spark, table), RowFactory.create("c1", 120));
 *     }
 * }
 * }</pre>
 *
 * <p>Each test gets automatic session isolation (and its own {@code newSession()} when
 * {@code parallel = true}), fresh never-reused {@code SparkyPaths}, and an auto-closing in-memory
 * {@code KafkaBroker} whenever a {@code @BeforeEach}, {@code @Test}, or {@code @AfterEach} method
 * requests one (all lifecycle methods of a test receive the same per-test instances).
 * {@code -Dsparky.profile} / {@code SPARKY_PROFILE} still overrides the profile from the build.</p>
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Documented
@ExtendWith(SparkyExtension.class)
public @interface SparkyTest {

    /** Sparky profile level (default: {@code PLAN_REWRITES}); overridden by {@code -Dsparky.profile} / {@code SPARKY_PROFILE}. */
    ProfileLevel profile() default ProfileLevel.PLAN_REWRITES;

    /**
     * Components to wire in. When empty (default), {@code DELTA_LAKE} is added automatically if
     * {@code delta-spark} is on the test classpath.
     */
    SparkyComponents[] components() default {};

    /**
     * When {@code true}, each test receives its own {@code spark.newSession()} and uses
     * parallel-safe isolation (leaving shared caches and catalog alone).
     */
    boolean parallel() default false;
}
