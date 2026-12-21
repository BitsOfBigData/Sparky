package com.bitsofbigdata.sparky.testkit.junit;

import java.util.Optional;

import com.bitsofbigdata.sparky.testkit.SparkyTestContext;
import com.bitsofbigdata.sparky.testkit.SparkyTestScope;
import com.bitsofbigdata.sparky.testkit.ScopedKafka;
import com.bitsofbigdata.sparky.Profile;
import com.bitsofbigdata.sparky.ProfileLevel;
import com.bitsofbigdata.sparky.SparkyComponents;
import com.bitsofbigdata.sparky.SparkyProfiles;
import com.bitsofbigdata.sparky.testkit.SparkyPaths;
import com.bitsofbigdata.sparky.testkit.SparkyTestSession;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolutionException;
import org.junit.jupiter.api.extension.ParameterResolver;

/** Adapts the shared test context to JUnit's per-invocation store. */
@com.bitsofbigdata.sparky.InternalApi
public final class SparkyExtension implements BeforeEachCallback, AfterEachCallback, ParameterResolver {

    private static final ExtensionContext.Namespace NAMESPACE = ExtensionContext.Namespace.create(SparkyExtension.class);
    private static final String SCOPE = "scope";

    @Override
    public void beforeEach(ExtensionContext context) {
        SparkyTest cfg = findConfig(context);
        boolean configured = cfg != null && (cfg.profile().length > 0 || cfg.components().length > 0);
        SparkyTestContext runtime = !configured && SparkyTestContext.isInitialized()
            ? SparkyTestContext.current() : SparkyTestContext.forTests(resolveProfile(cfg));
        String label = context.getTestMethod().map(m -> m.getName()).orElse("");
        context.getStore(NAMESPACE).put(SCOPE, runtime.openTest(label));
    }

    @Override
    public void afterEach(ExtensionContext context) {
        SparkyTestScope scope = context.getStore(NAMESPACE).remove(SCOPE, SparkyTestScope.class);
        if (scope != null) scope.finish(context.getExecutionException().isPresent());
    }

    @Override
    public boolean supportsParameter(ParameterContext parameterContext, ExtensionContext extensionContext) {
        Class<?> type = parameterContext.getParameter().getType();
        return type == SparkSession.class || type == ScopedKafka.class ||
               type == SparkyPaths.class || type == SparkyTestScope.class;
    }

    @Override
    public Object resolveParameter(ParameterContext parameterContext, ExtensionContext context) {
        Class<?> type = parameterContext.getParameter().getType();
        SparkyTestScope scope = context.getStore(NAMESPACE).get(SCOPE, SparkyTestScope.class);
        if (scope == null) throw new ParameterResolutionException("Sparky resources require a test invocation");
        if (type == SparkSession.class) return scope.spark();
        if (type == SparkyPaths.class) return scope.paths();
        if (type == ScopedKafka.class) return scope.kafka();
        return scope;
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

}
