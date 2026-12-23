from datetime import datetime
from decimal import Decimal

import pytest

from payments_lakehouse.transforms import (
    DIM_CUSTOMER_DDL,
    SILVER_TXN_COLUMNS,
    SILVER_TXN_DDL,
    apply_dq_rules,
    clean_transactions,
    ddl,
    dedupe_latest,
    default_dq_rules,
    prepare_customer_changes,
    scd2_merge_sql,
    split_valid_invalid,
    upsert_merge_sql,
)

BRONZE_TXN_SCHEMA = (
    "txn_id STRING, customer_id STRING, merchant_id STRING, amount STRING, currency STRING, "
    "txn_type STRING, status STRING, payment_method STRING, event_ts STRING, updated_at STRING, "
    "_rescued_data STRING, _ingested_at TIMESTAMP, _source_file STRING"
)
INGESTED = datetime(2026, 10, 30, 12, 0)
CURRENCIES = ["USD", "EUR", "GBP", "INR"]


def _bronze(spark, rows):
    return spark.createDataFrame(rows, BRONZE_TXN_SCHEMA)


def _row(txn_id, amount="10.50", currency="USD", customer="C1", event="2026-10-30T10:00:00Z",
         updated="2026-10-30T10:01:00Z", status="SETTLED", rescued=None, ingested=INGESTED):
    return (txn_id, customer, "M1", amount, currency, "PURCHASE", status, "CARD", event, updated,
            rescued, ingested, "file.json")


def test_clean_transactions_types_noise_and_drift(spark):
    df = _bronze(spark, [
        _row(" T1 ", amount="12.345", currency=" usd ", customer=" c1 "),
        _row("T2", amount="N/A", rescued='{"channel":"mobile","_file_path":"x"}'),
        _row("T3", event="2026-10-20T10:00:00Z"),
    ])
    out = {r.txn_id: r for r in clean_transactions(df, late_arrival_days=2).collect()}
    assert out["T1"].amount == Decimal("12.35")
    assert (out["T1"].currency, out["T1"].customer_id) == ("USD", "C1")
    assert out["T2"].amount is None  # try_cast: no ANSI failure
    assert out["T2"].channel == "MOBILE"  # recovered from _rescued_data (schema drift)
    assert out["T3"].is_late_arriving is True and out["T1"].is_late_arriving is False


def test_dedupe_latest_keeps_newest_version(spark):
    df = clean_transactions(_bronze(spark, [
        _row("T1", status="AUTHORIZED", updated="2026-10-30T10:01:00Z"),
        _row("T1", status="SETTLED", updated="2026-10-30T12:00:00Z"),
        _row("T1", status="SETTLED", updated="2026-10-30T12:00:00Z"),  # exact duplicate
    ]))
    out = dedupe_latest(df, ["txn_id"], ["updated_at", "_bronze_ingested_at"]).collect()
    assert len(out) == 1 and out[0].status == "SETTLED"


def test_dq_rules_flag_and_split(spark):
    df = clean_transactions(_bronze(spark, [
        _row("T1"),
        _row("T2", amount="-5"),
        _row("T3", currency="XXX", customer=None),
        _row("T4", currency=None),
    ]))
    checked = apply_dq_rules(df, default_dq_rules(CURRENCIES))
    failures = {r.txn_id: set(r.dq_failures) for r in checked.collect()}
    assert failures["T1"] == set()
    assert failures["T2"] == {"amount_positive"}
    assert failures["T3"] == {"currency_supported", "customer_id_not_null"}
    assert failures["T4"] == {"currency_supported"}  # NULL result counts as a failure
    valid, invalid = split_valid_invalid(checked)
    assert [r.txn_id for r in valid.collect()] == ["T1"]
    assert invalid.count() == 3


@pytest.fixture()
def silver_txn_table(spark):
    spark.sql("DROP TABLE IF EXISTS silver_txn")
    spark.sql(ddl(SILVER_TXN_DDL, "silver_txn"))
    yield "silver_txn"
    spark.sql("DROP TABLE IF EXISTS silver_txn")


def _merge_txns(spark, rows, table):
    from pyspark.sql import functions as F

    df = clean_transactions(_bronze(spark, rows))
    latest = dedupe_latest(df, ["txn_id"], ["updated_at", "_bronze_ingested_at"]) \
        .withColumn("_silver_updated_at", F.current_timestamp()).select(*SILVER_TXN_COLUMNS)
    latest.createOrReplaceTempView("txn_updates")
    spark.sql(upsert_merge_sql(table, "txn_updates"))


def test_upsert_is_idempotent_and_ignores_older_versions(spark, silver_txn_table):
    _merge_txns(spark, [_row("T1", status="AUTHORIZED", updated="2026-10-30T10:01:00Z"), _row("T2")],
                silver_txn_table)
    _merge_txns(spark, [_row("T1", status="SETTLED", updated="2026-10-30T12:00:00Z")], silver_txn_table)
    _merge_txns(spark, [_row("T1", status="AUTHORIZED", updated="2026-10-30T10:01:00Z")],
                silver_txn_table)  # late, older re-send
    _merge_txns(spark, [_row("T2")], silver_txn_table)  # replay
    rows = {r.txn_id: r.status for r in spark.table(silver_txn_table).collect()}
    assert rows == {"T1": "SETTLED", "T2": "SETTLED"}


CUSTOMER_SCHEMA = ("customer_id STRING, full_name STRING, email STRING, country STRING, segment STRING, "
                   "risk_tier STRING, updated_at STRING, _ingested_at TIMESTAMP")


def _cust(cid, risk="LOW", country="DE", updated="2026-08-01T00:00:00Z", email="a@x.com"):
    return (cid, "anna  schmidt", email, country, "retail", risk, updated, INGESTED)


def test_prepare_customer_changes_normalises_and_hashes(spark):
    df = spark.createDataFrame([
        _cust("C1", email="  A@X.COM", country=" de "),
        _cust("C2"),
        _cust("C2", risk="HIGH", updated="2026-09-01T00:00:00Z"),
    ], CUSTOMER_SCHEMA)
    out = {r.customer_id: r for r in prepare_customer_changes(df).collect()}
    assert out["C1"].email == "a@x.com" and out["C1"].country == "DE" and out["C1"].segment == "RETAIL"
    assert out["C2"].risk_tier == "HIGH"  # latest version wins
    assert out["C1"].attr_hash != out["C2"].attr_hash


@pytest.fixture()
def dim_table(spark):
    spark.sql("DROP TABLE IF EXISTS dim_customer")
    spark.sql(ddl(DIM_CUSTOMER_DDL, "dim_customer"))
    yield "dim_customer"
    spark.sql("DROP TABLE IF EXISTS dim_customer")


def _apply_scd2(spark, rows, table):
    prepare_customer_changes(spark.createDataFrame(rows, CUSTOMER_SCHEMA)).createOrReplaceTempView("chg")
    spark.sql(scd2_merge_sql(table, "chg"))


def test_scd2_merge_versions_history_and_is_idempotent(spark, dim_table):
    _apply_scd2(spark, [_cust("C1"), _cust("C2")], dim_table)
    change = [_cust("C1", risk="HIGH", updated="2026-10-01T00:00:00Z"), _cust("C2"), _cust("C3")]
    _apply_scd2(spark, change, dim_table)
    _apply_scd2(spark, change, dim_table)  # re-run must be a no-op
    _apply_scd2(spark, [_cust("C2", risk="MEDIUM", updated="2026-07-01T00:00:00Z")], dim_table)  # stale

    rows = spark.table(dim_table).collect()
    c1 = sorted([r for r in rows if r.customer_id == "C1"], key=lambda r: r.effective_from)
    assert len(rows) == 4
    assert [r.risk_tier for r in c1] == ["LOW", "HIGH"]
    assert c1[0].is_current is False and c1[0].effective_to == c1[1].effective_from
    assert c1[1].is_current is True and c1[1].effective_to is None
    assert {r.customer_id for r in rows if r.is_current} == {"C1", "C2", "C3"}
    assert [r.risk_tier for r in rows if r.customer_id == "C2"] == ["LOW"]
