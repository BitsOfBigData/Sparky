package com.bitsofbigdata.sparky;

/**
 * Libraries a profile wires into the session, each with its own tuning per profile level.
 * Every component lives in its own module (see {@link #artifact()}), found through
 * {@code ServiceLoader} ({@code com.bitsofbigdata.sparky.ComponentSupport}).
 */
@com.bitsofbigdata.sparky.Stable
public enum SparkyComponents {
    /** Delta Lake: extension + catalog, commit/snapshot tuning, driver-side state and in-memory DML on {@code patchedEngine}. */
    DELTA_LAKE("sparky-delta-lake"),
    /** Apache Iceberg: extension + catalog, planning/write tuning, driver-side optimizations and in-memory DML on {@code patchedEngine}. */
    ICEBERG("sparky-iceberg"),
    /** Apache Kafka: fast client/connector tuning on real brokers, and pooled clients on {@code patchedEngine}. */
    KAFKA("sparky-kafka"),
    /** Automatically detect available components from the classpath (default when no components are passed). */
    AUTO_DETECT("sparky-core"),
    /** Explicitly disable all optional components (plain Spark only). */
    NONE("sparky-core");

    private final String artifact;

    SparkyComponents(String artifact) {
        this.artifact = artifact;
    }

    /** The Sparky module that implements this component. */
    public String artifact() {
        return artifact;
    }

    /** True for concrete library components (false for {@link #AUTO_DETECT} and {@link #NONE}). */
    public boolean isConcrete() {
        return this != AUTO_DETECT && this != NONE;
    }
}
