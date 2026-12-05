package com.bitsofbigdata.sparky;

import java.util.Map;

/** The public API as Java code sees it (compiled, so a Scala-only API change breaks the build). */
public final class JavaApiUsage {
    private JavaApiUsage() {}

    public static Profile planRewritesProfile() {
        return SparkyProfiles.planRewrites();
    }

    public static Profile withoutCodegen() {
        return SparkyProfiles.singleNodeConfig().without("codegen");
    }

    /** Not called by the tests (one SparkContext per JVM); it only has to compile. */
    public static org.apache.spark.sql.SparkSession session() {
        return SparkySession.builder()
            .profile(SparkyProfiles.patchedEngine())
            .appName("java")
            .config("spark.sql.session.timeZone", "UTC")
            .config(Map.of("spark.sql.ansi.enabled", "true"))
            .getOrCreate();
    }

    public static ProfileLevel level() {
        return ProfileLevel.fromName(SparkyProfiles.planRewrites().name());
    }
}
