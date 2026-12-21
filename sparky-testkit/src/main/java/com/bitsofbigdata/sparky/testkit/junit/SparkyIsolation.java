package com.bitsofbigdata.sparky.testkit.junit;

import java.util.Map;

import com.bitsofbigdata.sparky.testkit.Isolation;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.function.ThrowingSupplier;
import scala.Option;
import com.bitsofbigdata.sparky.internal.JavaCompat;

/**
 * Optional JUnit 5/6 extension and helpers to isolate tests sharing a SparkSession (see
 * {@code Isolation.Snapshot}). Works with {@code @ExtendWith(SparkyIsolation.class)} for sequential
 * tests or {@code @RegisterExtension static final SparkyIsolation isolation = SparkyIsolation.parallel();}
 * for concurrent tests. For full injection ({@code SparkSession}, {@code ScopedKafka}, {@code TestPaths}),
 * use {@link SparkyTest}.
 */
@com.bitsofbigdata.sparky.Experimental
public final class SparkyIsolation implements BeforeEachCallback, AfterEachCallback {

    private static final ExtensionContext.Namespace NAMESPACE = ExtensionContext.Namespace.create(SparkyIsolation.class);

    private final Isolation.Options options;

    public SparkyIsolation() {
        this(Isolation.defaultOptions());
    }

    public SparkyIsolation(Isolation.Options options) {
        this.options = options;
    }

    /** Isolation options safe for parallel tests sharing one SparkContext. */
    public static SparkyIsolation parallel() {
        return new SparkyIsolation(Isolation.parallelOptions());
    }

    @Override
    public void beforeEach(ExtensionContext context) {
        Option<SparkSession> active = activeSession();
        if (active.isDefined()) {
            context.getStore(NAMESPACE).put("snapshot", Isolation.snapshot(active.get(), options));
        }
    }

    @Override
    public void afterEach(ExtensionContext context) {
        Isolation.Snapshot snapshot = context.getStore(NAMESPACE).remove("snapshot", Isolation.Snapshot.class);
        if (snapshot != null) {
            snapshot.restore();
        } else {
            // If the session was lazily created inside @Test, stop any lingering streams at minimum.
            Option<SparkSession> active = activeSession();
            if (active.isDefined() && options.stopStreams()) {
                Isolation.stopStreams(active.get());
            }
        }
    }

    private static Option<SparkSession> activeSession() {
        Option<SparkSession> active = SparkSession.getActiveSession();
        return active.isDefined() ? active : SparkSession.getDefaultSession();
    }

    /** Runs {@code body} with runtime SQL settings, then restores previous values. */
    public static void withConf(SparkSession spark, Map<String, String> settings, Executable body) {
        withConf(spark, settings, () -> {
            body.execute();
            return null;
        });
    }

    /** Runs {@code body} with runtime SQL settings, then restores previous values and returns its result. */
    public static <T> T withConf(SparkSession spark, Map<String, String> settings, ThrowingSupplier<T> body) {
        var pairs = JavaCompat.toScalaPairs(settings);
        return Isolation.withConf(spark, pairs, () -> {
            try {
                return body.get();
            } catch (Throwable t) {
                throw sneaky(t);
            }
        });
    }

    /** Runs {@code body}, then restores the session to its prior snapshot. */
    public static void isolated(SparkSession spark, Executable body) {
        isolated(spark, Isolation.defaultOptions(), body);
    }

    /** Runs {@code body}, then restores the session according to {@code options}. */
    public static void isolated(SparkSession spark, Isolation.Options options, Executable body) {
        Isolation.Snapshot snap = Isolation.snapshot(spark, options);
        try {
            body.execute();
        } catch (Throwable t) {
            throw sneaky(t);
        } finally {
            snap.restore();
        }
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> RuntimeException sneaky(Throwable t) throws E {
        throw (E) t;
    }
}
