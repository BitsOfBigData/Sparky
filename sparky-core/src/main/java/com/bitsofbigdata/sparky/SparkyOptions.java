package com.bitsofbigdata.sparky;

/**
 * Every setting of Sparky that you can change, by name (like Kafka's {@code ConsumerConfig}). Profiles set
 * them; use {@code SparkySession.builder().config(SparkyOptions.INLINE_COPY_CLOSURES, "false")} to override one.
 * Sizes are in bytes. Options of a component need its module.
 */
@Experimental
public final class SparkyOptions {
  private SparkyOptions() {}

  /** Fail instead of falling back when a plan or job cannot take Sparky's fast path. Default {@code false}. */
  public static final String STRICT = "spark.sparky.strict";

  /** Collapse single-partition shuffles into one stage. On in {@code planRewrites} and above. */
  public static final String SINGLE_STAGE_ENABLED = "spark.sparky.singleStage.enabled";

  /** Run analyzer and optimizer rules without timing them, also in {@code newSession()}. On in {@code planRewrites} and above. */
  public static final String FAST_RULE_EXEC_ENABLED = "spark.sparky.fastRuleExec.enabled";

  /** Keep typed operations on arrays correct with interpreted code. On in every Sparky profile. */
  public static final String TYPED_ARRAY_FIX_ENABLED = "spark.sparky.typedArrayFix.enabled";

  /** Run shuffle-free jobs on the calling thread. On in {@code patchedEngine}, the only profile that supports it. */
  public static final String INLINE_ENABLED = "spark.sparky.inline.enabled";

  /**
   * Inline jobs that contain your code (functions of typed and RDD operations, UDFs, aggregators) run it on a copy
   * per task, as Spark does: it cannot change driver-side objects and must be serializable. Default {@code true}.
   */
  public static final String INLINE_COPY_CLOSURES = "spark.sparky.inline.copyClosures";

  /**
   * With {@link #INLINE_COPY_CLOSURES}, copy Hadoop configurations in memory instead of through their slow
   * serialized form. Every task still gets its own. Set it before the session starts. Default {@code true}.
   */
  public static final String INLINE_COPY_CONF_IN_MEMORY = "spark.sparky.inline.copyConfInMemory.enabled";

  /**
   * {@code patchedEngine}: share the Hadoop configuration of file reads with the tasks instead of serializing it.
   * Set it before the session starts. Default {@code true}.
   */
  public static final String CONF_BROADCAST_BY_REFERENCE = "spark.sparky.confBroadcast.byReference.enabled";

  /**
   * {@code patchedEngine}: do not run Spark's closure cleaner on Spark's own functions. Yours are cleaned as usual.
   * Set it before the session starts. Default {@code true}.
   */
  public static final String TRUST_SPARK_CLOSURES = "spark.sparky.trustSparkClosures.enabled";

  /** Turn small PySpark {@code createDataFrame} inputs into local relations. On in {@code planRewrites} and above. */
  public static final String PYTHON_LOCAL_RELATION_ENABLED = "spark.sparky.python.localRelation.enabled";

  /** Most rows for {@link #PYTHON_LOCAL_RELATION_ENABLED}. Default {@code 10000}. */
  public static final String PYTHON_LOCAL_RELATION_MAX_ROWS = "spark.sparky.python.localRelation.maxRows";

  /** Largest pickled input for {@link #PYTHON_LOCAL_RELATION_ENABLED}. Default {@code 4194304}. */
  public static final String PYTHON_LOCAL_RELATION_MAX_BYTES = "spark.sparky.python.localRelation.maxBytes";

  /** Delta Lake: keep table state on the driver. On in {@code patchedEngine}. */
  public static final String DELTA_DRIVER_STATE_ENABLED = "spark.sparky.delta.driverState.enabled";

  /** Delta Lake: check for already written batches on the driver. On in {@code patchedEngine}. */
  public static final String DELTA_DRIVER_TXN_ENABLED = "spark.sparky.delta.driverTxn.enabled";

  /** Delta Lake: run MERGE, UPDATE and DELETE in memory. On in {@code patchedEngine}. */
  public static final String DELTA_IN_MEMORY_DML_ENABLED = "spark.sparky.delta.inMemoryDml.enabled";

  /** Delta Lake: largest table for {@link #DELTA_IN_MEMORY_DML_ENABLED}. */
  public static final String DELTA_IN_MEMORY_DML_MAX_BYTES = "spark.sparky.delta.inMemoryDml.maxBytes";

  /** Iceberg: read small tables on the driver. On in {@code patchedEngine}. */
  public static final String ICEBERG_DRIVER_STATE_ENABLED = "spark.sparky.iceberg.driverState.enabled";

  /** Iceberg: largest table for {@link #ICEBERG_DRIVER_STATE_ENABLED}. */
  public static final String ICEBERG_DRIVER_STATE_MAX_BYTES = "spark.sparky.iceberg.driverState.maxBytes";

  /** Iceberg: run MERGE, UPDATE, DELETE and INSERT in memory. On in {@code patchedEngine}. */
  public static final String ICEBERG_IN_MEMORY_DML_ENABLED = "spark.sparky.iceberg.inMemoryDml.enabled";

  /** Iceberg: largest table for {@link #ICEBERG_IN_MEMORY_DML_ENABLED}. */
  public static final String ICEBERG_IN_MEMORY_DML_MAX_BYTES = "spark.sparky.iceberg.inMemoryDml.maxBytes";

  /** Kafka: options for fast reads from a test broker. */
  public static final String KAFKA_FAST_OPTIONS_ENABLED = "spark.sparky.kafka.fastOptions.enabled";

  /** Kafka: reuse admin clients and consumers between queries. */
  public static final String KAFKA_POOLED_CLIENTS_ENABLED = "spark.sparky.kafka.pooledClients.enabled";

  /** Kafka: cheaper producer defaults for one broker ({@code acks=1}, not idempotent). */
  public static final String KAFKA_LEAN_PRODUCER_ENABLED = "spark.sparky.kafka.leanProducer.enabled";
}
