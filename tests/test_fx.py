from datetime import date
from decimal import Decimal

from pyspark.sql import functions as F

from payments_lakehouse.fx import build_daily_fx, build_fx_url, convert_to_reporting, parse_frankfurter_v2


def test_build_fx_url():
    url = build_fx_url("https://api.frankfurter.dev/v2/providers/ecb/rates", date(2026, 10, 1),
                       date(2026, 10, 30), "eur", ["usd", "gbp"])
    assert url == ("https://api.frankfurter.dev/v2/providers/ecb/rates"
                   "?from=2026-10-01&to=2026-10-30&base=EUR&quotes=GBP,USD")


def test_parse_frankfurter_v2_drops_bad_rows():
    payload = [
        {"date": "2026-10-30", "base": "EUR", "quote": "USD", "rate": 1.1172},
        {"date": "2026-10-30", "base": "EUR", "quote": "GBP", "rate": "bad"},
        {"date": "2026-10-30", "base": "EUR", "quote": "XAU", "rate": 0.0003},
        {"base": "EUR", "quote": "INR", "rate": 106.0},
    ]
    rows = parse_frankfurter_v2(payload, allowed_quotes={"USD", "GBP", "INR"})
    assert rows == [{"rate_date": date(2026, 10, 30), "base": "EUR", "quote": "USD", "rate": 1.1172}]


def test_build_daily_fx_carries_forward_weekend(spark):
    rates = spark.createDataFrame(
        [(date(2026, 10, 29), "USD", 1.113), (date(2026, 10, 30), "USD", 1.1172),
         (date(2026, 10, 30), "GBP", 0.8338)],
        "rate_date DATE, quote STRING, rate DOUBLE",
    )
    daily = {(r.rate_date, r.currency): r for r in
             build_daily_fx(rates, "2026-10-29", "2026-11-01").collect()}
    sunday_usd = daily[(date(2026, 11, 1), "USD")]
    assert sunday_usd.rate_per_base == 1.1172
    assert sunday_usd.source_rate_date == date(2026, 10, 30)
    assert sunday_usd.is_carried_forward is True
    assert (date(2026, 10, 29), "GBP") not in daily  # no rate before first publication
    assert daily[(date(2026, 10, 31), "EUR")].rate_per_base == 1.0
    assert len(daily) == 4 + 3 + 4  # USD 4 days, GBP 3 days, EUR base 4 days


def test_convert_to_reporting_uses_cross_rates(spark):
    fx = spark.createDataFrame(
        [(date(2026, 10, 30), "USD", 1.1, date(2026, 10, 30), False),
         (date(2026, 10, 30), "GBP", 0.8, date(2026, 10, 30), False),
         (date(2026, 10, 30), "EUR", 1.0, date(2026, 10, 30), False)],
        "rate_date DATE, currency STRING, rate_per_base DOUBLE, source_rate_date DATE, is_carried_forward BOOLEAN",
    )
    txns = spark.createDataFrame(
        [("t1", Decimal("100.00"), "GBP"), ("t2", Decimal("100.00"), "EUR"),
         ("t3", Decimal("50.00"), "USD"), ("t4", Decimal("10.00"), "XXX")],
        "txn_id STRING, amount DECIMAL(18,2), currency STRING",
    ).withColumn("txn_date", F.lit(date(2026, 10, 30)))
    out = {r.txn_id: r for r in convert_to_reporting(txns, fx, "USD").collect()}
    assert out["t1"].amount_usd == Decimal("137.50")
    assert out["t2"].amount_usd == Decimal("110.00")
    assert out["t3"].amount_usd == Decimal("50.00")
    assert out["t4"].amount_usd is None
    assert out["t1"].fx_rate_date == date(2026, 10, 30)
