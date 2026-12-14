"""10 tests covering Iceberg order ingestion, FX conversion, quarantine, UDFs, and cancellations."""

from __future__ import annotations

from warehouse.pipeline import cancel_orders, delete_cancelled_orders, ingest_orders, upsert_customers

from .conftest import d, make_customers, make_orders, ts


def _seed_customers(spark, tables):
    upsert_customers(
        spark,
        make_customers(
            spark,
            [
                ("c1", "Alice", "EU", "GOLD", True, ts(8)),
                ("c2", "Bob", "US", "SILVER", True, ts(8)),
                ("c3", "Inactive", "EU", "BRONZE", False, ts(8)),
            ],
        ),
        tables,
    )


def test_valid_order_ingested_and_audited(spark, tables):
    _seed_customers(spark, tables)
    orders = make_orders(spark, [("o1", "c1", "SKU-1", "EU", d(1), 2, 5000, "USD", "CONFIRMED")])
    ingest_orders(spark, orders, tables)
    row = spark.table(tables.orders).collect()[0]
    assert (row.order_id, row.usd_amount_cents, row.risk_tag) == ("o1", 10000, "LOW")
    assert spark.table(tables.audit_log).count() == 1
    assert spark.table(tables.dead_letter).count() == 0


def test_empty_orders_batch_is_noop(spark, tables):
    _seed_customers(spark, tables)
    ingest_orders(spark, make_orders(spark, []), tables)
    assert spark.table(tables.orders).count() == 0
    assert spark.table(tables.dead_letter).count() == 0


def test_multi_currency_conversion_to_usd_cents(spark, tables):
    _seed_customers(spark, tables)
    orders = make_orders(
        spark,
        [
            ("o1", "c1", "SKU-1", "EU", d(1), 1, 10000, "EUR", "CONFIRMED"),
            ("o2", "c2", "SKU-2", "US", d(1), 1, 10000, "GBP", "CONFIRMED"),
            ("o3", "c1", "SKU-3", "EU", d(1), 4, 10000, "PLN", "CONFIRMED"),
        ],
    )
    ingest_orders(spark, orders, tables)
    amounts = {r.order_id: r.usd_amount_cents for r in spark.table(tables.orders).collect()}
    assert amounts == {"o1": 11000, "o2": 12500, "o3": 10000}


def test_python_udf_risk_classification_tiers(spark, tables):
    _seed_customers(spark, tables)
    orders = make_orders(
        spark,
        [
            ("o-low", "c1", "S1", "EU", d(1), 1, 1000, "USD", "CONFIRMED"),
            ("o-med", "c1", "S2", "EU", d(1), 1, 30000, "USD", "CONFIRMED"),
            ("o-high-amt", "c2", "S3", "US", d(1), 2, 60000, "USD", "CONFIRMED"),
            ("o-high-qty", "c2", "S4", "US", d(1), 60, 100, "USD", "CONFIRMED"),
        ],
    )
    ingest_orders(spark, orders, tables)
    tags = {r.order_id: r.risk_tag for r in spark.table(tables.orders).collect()}
    assert tags == {"o-low": "LOW", "o-med": "MEDIUM", "o-high-amt": "HIGH", "o-high-qty": "HIGH"}


def test_quarantines_invalid_quantity_and_negative_price(spark, tables):
    _seed_customers(spark, tables)
    orders = make_orders(
        spark,
        [
            ("o-zero", "c1", "S1", "EU", d(1), 0, 1000, "USD", "CONFIRMED"),
            ("o-neg", "c1", "S2", "EU", d(1), 2, -500, "USD", "CONFIRMED"),
            ("o-ok", "c1", "S3", "EU", d(1), 1, 1000, "USD", "CONFIRMED"),
        ],
    )
    ingest_orders(spark, orders, tables)
    assert spark.table(tables.orders).count() == 1
    reasons = {r.order_id: r.reason for r in spark.table(tables.dead_letter).collect()}
    assert reasons == {"o-zero": "INVALID_QUANTITY", "o-neg": "NEGATIVE_PRICE"}


def test_quarantines_unknown_and_inactive_customers_and_bad_currency(spark, tables):
    _seed_customers(spark, tables)
    orders = make_orders(
        spark,
        [
            ("o-unk", "c999", "S1", "EU", d(1), 1, 1000, "USD", "CONFIRMED"),
            ("o-inact", "c3", "S2", "EU", d(1), 1, 1000, "USD", "CONFIRMED"),
            ("o-fx", "c1", "S3", "EU", d(1), 1, 1000, "JPY", "CONFIRMED"),
        ],
    )
    ingest_orders(spark, orders, tables)
    assert spark.table(tables.orders).count() == 0
    reasons = {r.order_id: r.reason for r in spark.table(tables.dead_letter).collect()}
    assert reasons == {
        "o-unk": "UNKNOWN_CUSTOMER",
        "o-inact": "INACTIVE_CUSTOMER",
        "o-fx": "UNSUPPORTED_CURRENCY",
    }


def test_region_falls_back_to_customer_region_when_null(spark, tables):
    _seed_customers(spark, tables)
    orders = make_orders(spark, [("o1", "c2", "S1", None, d(1), 1, 5000, "USD", "CONFIRMED")])
    ingest_orders(spark, orders, tables)
    assert spark.table(tables.orders).collect()[0].region == "US"


def test_dedup_duplicate_order_ids_within_batch(spark, tables):
    _seed_customers(spark, tables)
    orders = make_orders(
        spark,
        [
            ("o1", "c1", "S1", "EU", d(1), 1, 2000, "USD", "CONFIRMED"),
            ("o1", "c1", "S1", "EU", d(2), 1, 3500, "USD", "CONFIRMED"),
        ],
    )
    ingest_orders(spark, orders, tables)
    rows = spark.table(tables.orders).collect()
    assert len(rows) == 1
    assert rows[0].order_date == d(2) and rows[0].usd_amount_cents == 3500


def test_merge_overwrites_existing_order_on_reingestion(spark, tables):
    _seed_customers(spark, tables)
    ingest_orders(spark, make_orders(spark, [("o1", "c1", "S1", "EU", d(1), 1, 2000, "USD", "CONFIRMED")]), tables)
    ingest_orders(spark, make_orders(spark, [("o1", "c1", "S1", "EU", d(1), 3, 2000, "USD", "REFUNDED")]), tables)
    row = spark.table(tables.orders).collect()[0]
    assert (row.quantity, row.usd_amount_cents, row.status) == (3, 6000, "REFUNDED")


def test_cancel_and_delete_cancelled_orders(spark, tables):
    _seed_customers(spark, tables)
    ingest_orders(
        spark,
        make_orders(
            spark,
            [
                ("o1", "c1", "S1", "EU", d(1), 1, 1000, "USD", "CONFIRMED"),
                ("o2", "c2", "S2", "US", d(2), 2, 1500, "USD", "CONFIRMED"),
                ("o3", "c1", "S3", "EU", d(3), 1, 2000, "USD", "CONFIRMED"),
            ],
        ),
        tables,
    )
    cancel_orders(spark, ["o1", "o3"], tables)
    assert spark.table(tables.orders).filter("status = 'CANCELLED'").count() == 2
    delete_cancelled_orders(spark, tables)
    remaining = [r.order_id for r in spark.table(tables.orders).collect()]
    assert remaining == ["o2"]
