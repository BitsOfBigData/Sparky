"""Paths and schemas for the Delta Lake streaming payment ledger."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from pyspark.sql import types as T


@dataclass(frozen=True)
class LedgerPaths:
    root: Path

    @property
    def payments(self) -> str:
        return str(self.root / "payments")

    @property
    def account_balances(self) -> str:
        return str(self.root / "account_balances")

    @property
    def dead_letter(self) -> str:
        return str(self.root / "dead_letter")

    @property
    def customers(self) -> str:
        return str(self.root / "customers")

    @property
    def ledger_audit(self) -> str:
        return str(self.root / "ledger_audit")

    @property
    def checkpoint_payments(self) -> str:
        return str(self.root / "chk_payments")

    @property
    def checkpoint_audit(self) -> str:
        return str(self.root / "chk_audit")

    @property
    def checkpoint_files(self) -> str:
        return str(self.root / "chk_files")


PAYMENT_EVENT_SCHEMA = T.StructType(
    [
        T.StructField("payment_id", T.StringType(), True),
        T.StructField("account_id", T.StringType(), True),
        T.StructField("amount_cents", T.LongType(), True),
        T.StructField("currency", T.StringType(), True),
        T.StructField("status", T.StringType(), True),
        T.StructField("event_ts", T.LongType(), True),
        T.StructField("country", T.StringType(), True),
    ]
)

CUSTOMER_DIM_SCHEMA = T.StructType(
    [
        T.StructField("account_id", T.StringType(), False),
        T.StructField("tier", T.StringType(), False),
        T.StructField("frozen", T.BooleanType(), False),
    ]
)

FX_RATES = {
    "USD": 1.0,
    "EUR": 1.10,
    "GBP": 1.25,
    "PLN": 0.25,
}
