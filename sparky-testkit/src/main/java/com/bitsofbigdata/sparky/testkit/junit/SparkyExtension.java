package com.bitsofbigdata.sparky.testkit.junit;

import java.util.Optional;

import com.bitsofbigdata.sparky.KafkaBroker;
import com.bitsofbigdata.sparky.Profile;
import com.bitsofbigdata.sparky.ProfileLevel;
import com.bitsofbigdata.sparky.SparkyComponents;
import com.bitsofbigdata.sparky.SparkyExtensions;
import com.bitsofbigdata.sparky.SparkyProfiles;
import com.bitsofbigdata.sparky.testkit.Isolation;
import com.bitsofbigdata.sparky.testkit.SparkyPaths;
import com.bitsofbigdata.sparky.testkit.SparkyTestSession;
import com.bitsofbigdata.sparky.testkit.TestPaths;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolutionException;
import org.junit.jupiter.api.extension.ParameterResolver;

/**
 * JUnit 5/6 extension behind {@link SparkyTest}. Manages per-test session isolation, fresh
 * {@link TestPaths}, and on-demand auto-closing {@link KafkaBroker} parameter injection.
 */
public final class SparkyExtension implements BeforeEachCallback, AfterEachCallback, ParameterResolver {

    private static final ExtensionContext.Namespace NAMESPACE = ExtensionContext.Namespace.create(SparkyExtension.class);
    private static final String KEY_SESSION  = "session";
    private static final String KEY_SNAPSHOT = "snapshot";
    private static final String KEY_KAFKA    = "kafka";
    private static final String KEY_PATHS    = "paths";

    @Override
    public void beforeEach(ExtensionContext context) {
        SparkyTest cfg = findConfig(context);
        boolean parallel = cfg != null && cfg.parallel();
        SparkSession root = SparkyTestSession.getOrCreate(resolveProfile(cfg));
        SparkSession session = parallel ? root.newSession() : root;
        Isolation.Options opts = parallel ? Isolation.parallelOptions() : Isolation.defaultOptions();

        ExtensionContext.Store store = context.getStore(NAMESPACE);
        store.put(KEY_SESSION, session);
        store.put(KEY_SNAPSHOT, Isolation.snapshot(session, opts));
        store.put(KEY_PATHS, TestPaths.scoped(context.getTestMethod().map(m -> m.getName()).orElse("")));
    }

    @Override
    public void afterEach(ExtensionContext context) {
        ExtensionContext.Store store = context.getStore(NAMESPACE);
        Throwable primary = null;

        KafkaBroker kafka = store.remove(KEY_KAFKA, KafkaBroker.class);
        if (kafka != null) {
            try {
                kafka.close();
            } catch (Throwable t) {
                primary = t;
            }
        }

        Isolation.Snapshot snapshot = store.remove(KEY_SNAPSHOT, Isolation.Snapshot.class);
        if (snapshot != null) {
            try {
                snapshot.restore();
            } catch (Throwable t) {
                if (primary != null) primary.addSuppressed(t);
                else primary = t;
            }
        }

        store.remove(KEY_SESSION);
        store.remove(KEY_PATHS);

        if (primary != null) throw sneaky(primary);
    }

    @Override
    public boolean supportsParameter(ParameterContext parameterContext, ExtensionContext extensionContext)
            throws ParameterResolutionException {
        Class<?> type = parameterContext.getParameter().getType();
        return type == SparkSession.class || type == KafkaBroker.class || type == SparkyPaths.class;
    }

    @Override
    public Object resolveParameter(ParameterContext parameterContext, ExtensionContext extensionContext)
            throws ParameterResolutionException {
        Class<?> type = parameterContext.getParameter().getType();
        ExtensionContext.Store store = extensionContext.getStore(NAMESPACE);
        if (type == SparkSession.class) {
            return store.get(KEY_SESSION, SparkSession.class);
        }
        if (type == SparkyPaths.class) {
            return store.get(KEY_PATHS, SparkyPaths.class);
        }
        if (type == KafkaBroker.class) {
            KafkaBroker existing = store.get(KEY_KAFKA, KafkaBroker.class);
            if (existing == null) {
                existing = SparkyExtensions.InMemoryKafka().newBroker();
                store.put(KEY_KAFKA, existing);
            }
            return existing;
        }
        throw new ParameterResolutionException("Unsupported @SparkyTest parameter type: " + type.getName());
    }

    private static SparkyTest findConfig(ExtensionContext context) {
        Optional<Class<?>> cls = context.getTestClass();
        while (cls.isPresent()) {
            SparkyTest ann = cls.get().getAnnotation(SparkyTest.class);
            if (ann != null) return ann;
            cls = Optional.ofNullable(cls.get().getEnclosingClass());
        }
        return null;
    }

    private static Profile resolveProfile(SparkyTest cfg) {
        if (cfg == null) return SparkyTestSession.defaultProfile();
        ProfileLevel[] levels = cfg.profile();
        if (levels.length > 1) {
            throw new IllegalArgumentException(
                "sparky-testkit: @SparkyTest(profile = ...) accepts at most one ProfileLevel, got " + levels.length);
        }
        SparkyComponents[] components = cfg.components();
        if (levels.length == 0) {
            if (components.length == 0) return SparkyTestSession.defaultProfile();
            return SparkyProfiles.envConfigured(SparkyProfiles.planRewrites(components));
        }
        return SparkyProfiles.of(levels[0], components);
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> RuntimeException sneaky(Throwable t) throws E {
        throw (E) t;
    }
}
