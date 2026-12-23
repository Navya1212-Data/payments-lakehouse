"""FX ingestion (Frankfurter / ECB reference rates) and daily FX calendar + conversion logic."""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date
from typing import Any

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def build_fx_url(api_url: str, start: date, end: date, base: str, quotes: list[str]) -> str:
    params = {"from": start.isoformat(), "to": end.isoformat(), "base": base.upper(),
              "quotes": ",".join(sorted(q.upper() for q in quotes))}
    return f"{api_url}?{urllib.parse.urlencode(params, safe=',')}"


def fetch_json(url: str, timeout: int = 20, max_retries: int = 3, backoff_seconds: float = 2.0) -> Any:
    """GET with retries + exponential backoff. Raises the last error if all attempts fail."""
    last_error: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            req = urllib.request.Request(url, headers={"Accept": "application/json",
                                                       "User-Agent": "payments-lakehouse/0.1"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, OSError) as exc:
            last_error = exc
            if attempt < max_retries:
                time.sleep(backoff_seconds * 2 ** (attempt - 1))
    raise RuntimeError(f"FX API failed after {max_retries} attempts: {url}") from last_error


def parse_frankfurter_v2(payload: Any, allowed_quotes: set[str] | None = None) -> list[dict[str, Any]]:
    """Frankfurter v2 returns [{"date","base","quote","rate"}, ...]. Drops malformed rows."""
    if not isinstance(payload, list):
        raise ValueError(f"Unexpected FX payload type: {type(payload).__name__}")
    rows = []
    for item in payload:
        try:
            quote = str(item["quote"]).upper()
            rate = float(item["rate"])
            row = {"rate_date": date.fromisoformat(item["date"]), "base": str(item["base"]).upper(),
                   "quote": quote, "rate": rate}
        except (KeyError, TypeError, ValueError):
            continue
        if rate <= 0 or (allowed_quotes and quote not in allowed_quotes):
            continue
        rows.append(row)
    return rows


def build_daily_fx(rates: DataFrame, start_date: str, end_date: str, base_currency: str = "EUR") -> DataFrame:
    """Gap-free daily FX calendar (weekends/holidays carried forward from the last published rate).

    Input:  rate_date DATE, quote STRING, rate DOUBLE (units of quote per 1 base), one row per date/quote.
    Output: rate_date, currency, rate_per_base, source_rate_date, is_carried_forward.
    """
    spark = rates.sparkSession
    calendar = spark.range(1).select(
        F.explode(F.sequence(F.to_date(F.lit(start_date)), F.to_date(F.lit(end_date)))).alias("rate_date")
    )
    quotes = rates.select("quote").distinct()
    w = Window.partitionBy("quote").orderBy("rate_date").rowsBetween(Window.unboundedPreceding, 0)
    filled = (
        calendar.crossJoin(quotes)
        .join(rates.select("rate_date", "quote", "rate"), ["rate_date", "quote"], "left")
        .withColumn("rate_per_base", F.last("rate", ignorenulls=True).over(w))
        .withColumn("source_rate_date",
                    F.last(F.when(F.col("rate").isNotNull(), F.col("rate_date")), ignorenulls=True).over(w))
        .withColumn("is_carried_forward", F.col("rate").isNull())
        .filter(F.col("rate_per_base").isNotNull())
        .select("rate_date", F.col("quote").alias("currency"), "rate_per_base", "source_rate_date",
                "is_carried_forward")
    )
    base_rows = calendar.select(
        "rate_date",
        F.lit(base_currency.upper()).alias("currency"),
        F.lit(1.0).alias("rate_per_base"),
        F.col("rate_date").alias("source_rate_date"),
        F.lit(False).alias("is_carried_forward"),
    )
    return filled.unionByName(base_rows)


def convert_to_reporting(txns: DataFrame, fx_daily: DataFrame, reporting_currency: str = "USD") -> DataFrame:
    """Adds amount_usd, fx_rate_to_usd, fx_rate_date using cross rates via the EUR base.

    amount_usd = amount * (USD per EUR) / (CCY per EUR), at the transaction date's rate.
    Unknown currency/date -> NULL amount_usd (caught by DQ / visible in KPIs).
    """
    ccy = fx_daily.select(
        F.col("rate_date").alias("txn_date"), "currency",
        F.col("rate_per_base").alias("_ccy_per_base"), F.col("source_rate_date").alias("fx_rate_date"),
    )
    rep = fx_daily.filter(F.col("currency") == reporting_currency.upper()).select(
        F.col("rate_date").alias("txn_date"), F.col("rate_per_base").alias("_rep_per_base")
    )
    fx_rate = F.col("_rep_per_base") / F.col("_ccy_per_base")
    return (
        txns.join(ccy, ["txn_date", "currency"], "left")
        .join(rep, ["txn_date"], "left")
        .withColumn("fx_rate_to_usd", F.round(fx_rate, 8))
        .withColumn("amount_usd", F.round(F.col("amount").cast("double") * fx_rate, 2).cast("decimal(18,2)"))
        .drop("_ccy_per_base", "_rep_per_base")
    )
