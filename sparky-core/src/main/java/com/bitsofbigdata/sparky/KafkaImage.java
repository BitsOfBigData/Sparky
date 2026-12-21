package com.bitsofbigdata.sparky;

import java.util.Objects;

/**
 * Docker image preset for {@link SparkyExtensions#dockerKafka()}.
 *
 * <p>Prefer the {@code NATIVE_*} images ({@code apache/kafka-native:*}) for fast test startup
 * (~2-4 s instead of ~8-12 s for JVM images). Use {@link #of(String)} for any other version or
 * private registry mirror.
 */
@com.bitsofbigdata.sparky.Experimental
public final class KafkaImage {

    /** Apache Kafka 3.8 GraalVM native image ({@code apache/kafka-native:3.8.0}). */
    public static final KafkaImage NATIVE_3_8 = of("apache/kafka-native:3.8.0");

    /** Apache Kafka 3.9 GraalVM native image ({@code apache/kafka-native:3.9.0}). */
    public static final KafkaImage NATIVE_3_9 = of("apache/kafka-native:3.9.0");

    /** Apache Kafka 4.0 GraalVM native image ({@code apache/kafka-native:4.0.0}). */
    public static final KafkaImage NATIVE_4_0 = of("apache/kafka-native:4.0.0");

    /** Apache Kafka 3.8 JVM image ({@code apache/kafka:3.8.0}). */
    public static final KafkaImage JVM_3_8 = of("apache/kafka:3.8.0");

    /** Apache Kafka 3.9 JVM image ({@code apache/kafka:3.9.0}). */
    public static final KafkaImage JVM_3_9 = of("apache/kafka:3.9.0");

    /** Apache Kafka 4.0 JVM image ({@code apache/kafka:4.0.0}). */
    public static final KafkaImage JVM_4_0 = of("apache/kafka:4.0.0");

    /** Default image used by {@code SparkyExtensions.dockerKafka().start()}. */
    public static final KafkaImage DEFAULT = NATIVE_4_0;

    private final String image;

    private KafkaImage(String image) {
        this.image = image;
    }

    /** Creates a {@link KafkaImage} for any custom Docker image name (e.g. a private mirror). */
    public static KafkaImage of(String image) {
        Objects.requireNonNull(image, "image must not be null");
        String trimmed = image.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("Kafka Docker image must not be empty");
        }
        return new KafkaImage(trimmed);
    }

    /** The Docker image name (e.g. {@code apache/kafka-native:4.0.0}). */
    public String image() {
        return image;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) return true;
        if (!(other instanceof KafkaImage that)) return false;
        return image.equals(that.image);
    }

    @Override
    public int hashCode() {
        return image.hashCode();
    }

    @Override
    public String toString() {
        return image;
    }
}
