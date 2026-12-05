package com.bitsofbigdata.sparky.testkit.junit;

import com.bitsofbigdata.sparky.testkit.Isolation;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import scala.Option;

/**
 * Optional JUnit 5/6 extension that only undoes what each test did to the JVM's SparkSession (see
 * {@code Isolation.Snapshot}): streaming queries stopped, temporary views, tables and databases the
 * test created dropped, runtime settings restored, Spark's and Delta's caches cleared. It does not
 * create a session or inject anything: it uses whatever session is active (yours, or
 * {@code SparkyTestSession}'s), and does nothing while there is none.
 *
 * <pre>{@code
 * @ExtendWith(SparkyIsolation.class)
 * class DedupJobTest {
 *     static final SparkSession spark = SparkyTestSession.getOrCreate();
 *     ...
 * }
 * }</pre>
 */
public final class SparkyIsolation implements BeforeEachCallback, AfterEachCallback {

    private static final ExtensionContext.Namespace NAMESPACE = ExtensionContext.Namespace.create(SparkyIsolation.class);

    @Override
    public void beforeEach(ExtensionContext context) {
        Option<SparkSession> active = SparkSession.getActiveSession();
        if (active.isEmpty()) active = SparkSession.getDefaultSession();
        if (active.isDefined()) context.getStore(NAMESPACE).put("snapshot", Isolation.snapshot(active.get()));
    }

    @Override
    public void afterEach(ExtensionContext context) {
        Isolation.Snapshot snapshot = context.getStore(NAMESPACE).remove("snapshot", Isolation.Snapshot.class);
        if (snapshot != null) snapshot.restore();
    }
}
