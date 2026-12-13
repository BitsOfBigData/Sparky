package com.bitsofbigdata.sparky;

/**
 * Libraries a profile wires into the session, each with its own tuning per profile level.
 * Every component lives in its own module (see {@link #artifact()}), found through
 * {@code ServiceLoader} ({@code com.bitsofbigdata.sparky.ComponentSupport}).
 */
public enum SparkyComponents {
    /** Delta Lake: extension + catalog, commit/snapshot tuning, driver-side state and in-memory DML on {@code patchedEngine}. */
    DELTA_LAKE("sparky-delta-lake"),
    /** Apache Iceberg: extension + catalog, planning/write tuning, driver-side optimizations and in-memory DML on {@code patchedEngine}. */
    ICEBERG("sparky-iceberg");

    private final String artifact;

    SparkyComponents(String artifact) {
        this.artifact = artifact;
    }

    /** The Sparky module that implements this component. */
    public String artifact() {
        return artifact;
    }
}
