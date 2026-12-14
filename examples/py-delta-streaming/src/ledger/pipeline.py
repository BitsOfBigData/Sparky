"""Structured Streaming + foreachBatch + Delta Lake payment ledger pipeline."""

from __future__ import annotations

from typing import Iterable, Optional, Set
import pandas as pd
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window, functions as F, types as T

from .models import FX_RATES, LedgerPaths, PAYMENT_EVENT_SCHEMA

VALID_STATUSES = ("AUTHORIZED", "CAPTURED", "REFUNDED", "VOIDED")
STATUS_RANK = {"AUTHORIZED": 1, "CAPTURED": 2, "VOIDED": 2, "REFUNDED": 3}


@F.udf(T.IntegerType())
def compute_risk_score(usd_cents: Optional[int], country: Optional[str], status: Optional[str]) -> int:
    score = 0
    if usd_cents is not None:
        if usd_cents >= 500_000:
            score += 70
        elif usd_cents >= 100_000:
            score += 40
        elif usd_cents >= 25_000:
            score += 15
    if country in ("NG", "RU", "KP", "XX"):
        score += 40
    if status == "REFUNDED":
        score += 10
    return min(score, 100)


@F.pandas_udf(T.DoubleType())
def velocity_ratio(amounts: pd.Series) -> pd.Series:
    mean = float(amounts.mean()) if len(amounts) > 0 else 1.0
    denom = max(mean, 1.0)
    return (amounts.astype("float64") / denom).round(2)


class PaymentBatchProcessor:
    """Multi-table Delta Lake micro-batch processor invoked inside Structured Streaming `foreachBatch`."""

    def __init__(
        self,
        spark: SparkSession,
        paths: LedgerPaths,
        *,
        alert_bootstrap_servers: Optional[str] = None,
        alert_topic: str = "fraud-alerts",
        risk_threshold: int = 75,
        watchlist_accounts: Iterable[str] = (),
    ) -> None:
        self.spark = spark
        self.paths = paths
        self.alert_bootstrap_servers = alert_bootstrap_servers
        self.alert_topic = alert_topic
        self.risk_threshold = risk_threshold
        self._watchlist: Set[str] = set(watchlist_accounts)
        self._watchlist_bc = spark.sparkContext.broadcast(self._watchlist) if self._watchlist else None

    def process_batch(self, raw_df: DataFrame, batch_id: int) -> None:
        if raw_df.isEmpty():
            return

        if "value" in raw_df.columns and "payment_id" not in raw_df.columns:
            parsed = raw_df.select(
                F.col("value").cast("string").alias("_raw"),
                F.from_json(F.col("value").cast("string"), PAYMENT_EVENT_SCHEMA).alias("_p"),
            ).select("_raw", "_p.*")
        else:
            parsed = raw_df.withColumn("_raw", F.to_json(F.struct(*raw_df.columns)))

        fx_expr = F.lit(None).cast("double")
        for cur, rate in FX_RATES.items():
            fx_expr = F.when(F.col("currency") == cur, F.lit(rate)).otherwise(fx_expr)

        classified = (
            parsed.withColumn(
                "_reason",
                F.when(F.col("payment_id").isNull(), F.lit("MALFORMED_OR_MISSING_PAYMENT_ID"))
                .when(F.col("account_id").isNull(), F.lit("MISSING_ACCOUNT_ID"))
                .when(F.col("amount_cents").isNull() | (F.col("amount_cents") <= 0), F.lit("INVALID_AMOUNT"))
                .when(fx_expr.isNull(), F.lit("UNSUPPORTED_CURRENCY"))
                .when(~F.col("status").isin(*VALID_STATUSES), F.lit("INVALID_STATUS"))
                .otherwise(F.lit(None)),
            )
            .withColumn(
                "usd_cents",
                F.round(F.col("amount_cents") * fx_expr).cast("bigint"),
            )
        )

        bad = classified.filter(F.col("_reason").isNotNull()).select(
            F.col("payment_id"),
            F.col("account_id"),
            F.col("_reason").alias("reason"),
            F.col("_raw").alias("raw_payload"),
            F.lit(int(batch_id)).alias("batch_id"),
        )
        if not bad.isEmpty():
            bad.write.format("delta").mode("append").save(self.paths.dead_letter)

        valid = classified.filter(F.col("_reason").isNull()).drop("_reason", "_raw")
        if valid.isEmpty():
            return

        # Deduplicate within micro-batch: latest event_ts wins, tie-broken by status rank
        rank_expr = (
            F.when(F.col("status") == "REFUNDED", 3)
            .when(F.col("status").isin("CAPTURED", "VOIDED"), 2)
            .otherwise(1)
        )
        w = Window.partitionBy("payment_id").orderBy(F.col("event_ts").desc(), rank_expr.desc())
        deduped = (
            valid.withColumn("_rn", F.row_number().over(w))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
            .withColumn("risk_score", compute_risk_score(F.col("usd_cents"), F.col("country"), F.col("status")))
            .withColumn("velocity", velocity_ratio(F.col("usd_cents")))
        )

        if self._watchlist_bc is not None:
            wl_bc = self._watchlist_bc

            @F.udf(T.BooleanType())
            def on_watchlist(acc: Optional[str]) -> bool:
                return acc in wl_bc.value if acc is not None else False

            deduped = deduped.withColumn(
                "risk_score",
                F.when(on_watchlist(F.col("account_id")), F.lit(100)).otherwise(F.col("risk_score")),
            )

        # Optional customer dimension enrichment if customers Delta table exists
        if DeltaTable.isDeltaTable(self.spark, self.paths.customers):
            cust_dim = self.spark.read.format("delta").load(self.paths.customers).select(
                F.col("account_id").alias("_dim_acc"),
                F.col("tier").alias("customer_tier"),
                F.col("frozen").alias("account_frozen"),
            )
            deduped = (
                deduped.join(cust_dim, deduped["account_id"] == cust_dim["_dim_acc"], "left")
                .drop("_dim_acc")
                .withColumn("customer_tier", F.coalesce(F.col("customer_tier"), F.lit("STANDARD")))
                .withColumn("account_frozen", F.coalesce(F.col("account_frozen"), F.lit(False)))
            )
        else:
            deduped = deduped.withColumn("customer_tier", F.lit("STANDARD")).withColumn(
                "account_frozen", F.lit(False)
            )

        deduped = deduped.withColumn("last_batch_id", F.lit(int(batch_id)))

        # Capture previous payment states to compute exact net account balance deltas
        if DeltaTable.isDeltaTable(self.spark, self.paths.payments):
            prev_df = self.spark.read.format("delta").load(self.paths.payments).select(
                F.col("payment_id").alias("_prev_id"),
                F.col("status").alias("_prev_status"),
                F.col("usd_cents").alias("_prev_usd"),
                F.col("event_ts").alias("_prev_ts"),
            )
        else:
            prev_df = self.spark.createDataFrame(
                [],
                T.StructType(
                    [
                        T.StructField("_prev_id", T.StringType(), True),
                        T.StructField("_prev_status", T.StringType(), True),
                        T.StructField("_prev_usd", T.LongType(), True),
                        T.StructField("_prev_ts", T.LongType(), True),
                    ]
                ),
            )

        # Compute incremental balance delta per account BEFORE mutating `payments`
        # (so `prev_df` reads the true pre-batch payment states without lazy post-merge re-reads).
        applied = (
            deduped.join(prev_df, deduped["payment_id"] == prev_df["_prev_id"], "left")
            .filter(F.col("_prev_ts").isNull() | (F.col("event_ts") >= F.col("_prev_ts")))
        )

        def _signed_effect(status_col, usd_col):
            return (
                F.when(status_col == "CAPTURED", usd_col)
                .when(status_col == "REFUNDED", -usd_col)
                .otherwise(F.lit(0).cast("bigint"))
            )

        deltas = (
            applied.withColumn(
                "delta_cents",
                _signed_effect(F.col("status"), F.col("usd_cents"))
                - _signed_effect(F.col("_prev_status"), F.coalesce(F.col("_prev_usd"), F.lit(0).cast("bigint"))),
            )
            .groupBy("account_id")
            .agg(
                F.sum("delta_cents").cast("bigint").alias("delta_cents"),
                F.count("*").alias("delta_tx_count"),
                F.max("event_ts").alias("last_event_ts"),
            )
        )

        if not deltas.isEmpty():
            if not DeltaTable.isDeltaTable(self.spark, self.paths.account_balances):
                initial_bal = deltas.select(
                    "account_id",
                    F.col("delta_cents").alias("balance_cents"),
                    F.col("delta_tx_count").alias("tx_count"),
                    "last_event_ts",
                    (F.col("delta_cents") < 0).alias("overdrawn"),
                    (F.col("delta_cents") >= 100_000).alias("vip_eligible"),
                )
                initial_bal.write.format("delta").mode("overwrite").save(self.paths.account_balances)
            else:
                bal_dt = DeltaTable.forPath(self.spark, self.paths.account_balances)
                (
                    bal_dt.alias("t")
                    .merge(deltas.alias("s"), "t.account_id = s.account_id")
                    .whenMatchedUpdate(
                        set={
                            "balance_cents": "t.balance_cents + s.delta_cents",
                            "tx_count": "t.tx_count + s.delta_tx_count",
                            "last_event_ts": "GREATEST(t.last_event_ts, s.last_event_ts)",
                            "overdrawn": "(t.balance_cents + s.delta_cents) < 0",
                            "vip_eligible": "(t.balance_cents + s.delta_cents) >= 100000",
                        }
                    )
                    .whenNotMatchedInsert(
                        values={
                            "account_id": "s.account_id",
                            "balance_cents": "s.delta_cents",
                            "tx_count": "s.delta_tx_count",
                            "last_event_ts": "s.last_event_ts",
                            "overdrawn": "s.delta_cents < 0",
                            "vip_eligible": "s.delta_cents >= 100000",
                        }
                    )
                    .execute()
                )

        # Merge into payments Delta table (ignore stale timestamps)
        if not DeltaTable.isDeltaTable(self.spark, self.paths.payments):
            deduped.write.format("delta").mode("overwrite").save(self.paths.payments)
        else:
            dt = DeltaTable.forPath(self.spark, self.paths.payments)
            (
                dt.alias("t")
                .merge(deduped.alias("s"), "t.payment_id = s.payment_id")
                .whenMatchedUpdateAll(condition="s.event_ts >= t.event_ts")
                .whenNotMatchedInsertAll()
                .execute()
            )

        # Emit fraud alerts back to Kafka when alert broker is configured
        if self.alert_bootstrap_servers:
            alerts = deduped.filter(F.col("risk_score") >= self.risk_threshold).select(
                F.col("payment_id").cast("string").alias("key"),
                F.to_json(
                    F.struct("payment_id", "account_id", "usd_cents", "risk_score", "status", "country")
                ).alias("value"),
            )
            if not alerts.isEmpty():
                (
                    alerts.write.format("kafka")
                    .option("kafka.bootstrap.servers", self.alert_bootstrap_servers)
                    .option("topic", self.alert_topic)
                    .save()
                )


def run_kafka_payments_stream(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    paths: LedgerPaths,
    *,
    alert_topic: Optional[str] = "fraud-alerts",
    risk_threshold: int = 75,
    watchlist_accounts: Iterable[str] = (),
) -> None:
    """Run one availableNow micro-batch pass from Kafka -> foreachBatch Delta Lake."""
    processor = PaymentBatchProcessor(
        spark,
        paths,
        alert_bootstrap_servers=bootstrap_servers if alert_topic else None,
        alert_topic=alert_topic or "fraud-alerts",
        risk_threshold=risk_threshold,
        watchlist_accounts=watchlist_accounts,
    )
    query = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
        .writeStream.foreachBatch(processor.process_batch)
        .option("checkpointLocation", paths.checkpoint_payments)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()


def run_file_payments_stream(spark: SparkSession, input_dir: str, paths: LedgerPaths) -> None:
    """Run one availableNow pass from a JSON directory stream -> foreachBatch Delta Lake."""
    processor = PaymentBatchProcessor(spark, paths)
    query = (
        spark.readStream.schema(PAYMENT_EVENT_SCHEMA)
        .json(input_dir)
        .writeStream.foreachBatch(processor.process_batch)
        .option("checkpointLocation", paths.checkpoint_files)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()


def run_delta_to_audit_stream(spark: SparkSession, paths: LedgerPaths) -> None:
    """Delta-to-Delta streaming: stream payments Delta table via foreachBatch into audit summary."""

    def write_audit(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        summary = batch_df.select(
            "payment_id",
            "account_id",
            "usd_cents",
            "status",
            F.lit(int(batch_id)).alias("audit_batch_id"),
        )
        summary.write.format("delta").mode("append").save(paths.ledger_audit)

    query = (
        spark.readStream.format("delta")
        .option("ignoreChanges", "true")
        .load(paths.payments)
        .writeStream.foreachBatch(write_audit)
        .option("checkpointLocation", paths.checkpoint_audit)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()


def prune_zero_balance_accounts(spark: SparkSession, paths: LedgerPaths) -> None:
    dt = DeltaTable.forPath(spark, paths.account_balances)
    dt.delete("balance_cents = 0")


def apply_monthly_fee(spark: SparkSession, fee_cents: int, paths: LedgerPaths) -> None:
    dt = DeltaTable.forPath(spark, paths.account_balances)
    dt.update(
        condition="balance_cents > 0 AND NOT vip_eligible",
        set={
            "balance_cents": F.col("balance_cents") - F.lit(fee_cents),
            "overdrawn": (F.col("balance_cents") - F.lit(fee_cents)) < 0,
        },
    )


def freeze_high_risk_accounts(spark: SparkSession, paths: LedgerPaths, risk_threshold: int = 80) -> None:
    flagged = (
        spark.read.format("delta")
        .load(paths.payments)
        .filter(F.col("risk_score") >= risk_threshold)
        .select("account_id")
        .distinct()
    )
    dt = DeltaTable.forPath(spark, paths.customers)
    (
        dt.alias("t")
        .merge(flagged.alias("s"), "t.account_id = s.account_id")
        .whenMatchedUpdate(set={"frozen": F.lit(True)})
        .execute()
    )


def erase_account_gdpr(spark: SparkSession, account_id: str, paths: LedgerPaths) -> None:
    if DeltaTable.isDeltaTable(spark, paths.payments):
        DeltaTable.forPath(spark, paths.payments).delete(f"account_id = '{account_id}'")
    if DeltaTable.isDeltaTable(spark, paths.account_balances):
        DeltaTable.forPath(spark, paths.account_balances).delete(f"account_id = '{account_id}'")
    if DeltaTable.isDeltaTable(spark, paths.customers):
        DeltaTable.forPath(spark, paths.customers).delete(f"account_id = '{account_id}'")
