package com.bitsofbigdata.sparky;

/** How deep a profile reaches into Spark. Every level contains the previous one. */
public enum ProfileLevel {
    /** Spark settings only, for single-node tests (CI). Stock Spark semantics and results. */
    SINGLE_NODE_CONFIG("singleNodeConfig"),
    /** + plan rewrite rules ({@code SingleStageRule}). Same results as stock Spark. */
    PLAN_REWRITES("planRewrites"),
    /** + replaced Spark internals (inline jobs, driver-side Delta state, in-memory DML). Single writer, reliable storage. */
    PATCHED_ENGINE("patchedEngine");

    private final String profileName;

    ProfileLevel(String profileName) {
        this.profileName = profileName;
    }

    /** The profile's name, as in {@code SparkyProfiles} and {@code spark.sparky.profile}. */
    public String profileName() {
        return profileName;
    }

    public boolean includes(ProfileLevel other) {
        return compareTo(other) >= 0;
    }

    public static ProfileLevel fromName(String name) {
        for (ProfileLevel l : values()) {
            if (l.profileName.equalsIgnoreCase(name) || l.name().equalsIgnoreCase(name)) return l;
        }
        throw new IllegalArgumentException("unknown sparky profile '" + name
            + "' (known: singleNodeConfig, planRewrites, patchedEngine)");
    }
}
