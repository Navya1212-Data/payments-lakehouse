# Databricks notebook source
# MAGIC %md
# MAGIC # 04a · Silver — daily FX calendar (dedup revisions, carry forward weekends/holidays)

# COMMAND ----------

# MAGIC %run ./_bootstrap

# COMMAND ----------

from datetime import date

from payments_lakehouse.fx import build_daily_fx
from payments_lakehouse.transforms import dedupe_latest

target = cfg.table("silver", "fx_rates_daily")

with log_step(log, "silver_fx"):
    raw = spark.table(cfg.table("bronze", "fx_rates_raw")).filter(F.col("base") == cfg.fx["base"])
    latest = dedupe_latest(raw, ["rate_date", "quote"], ["_ingested_at"])  # newest publication wins
    lo, hi = latest.agg(F.min("rate_date"), F.max("rate_date")).first()
    if lo is None:
        raise ValueError("bronze.fx_rates_raw is empty - run 01_ingest_fx_api first")
    end = max(hi, date.today())  # carry the last rate forward to today
    daily = (build_daily_fx(latest, lo.isoformat(), end.isoformat(), cfg.fx["base"])
             .withColumn("_silver_updated_at", F.current_timestamp()))
    daily.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)

    present = {r[0] for r in spark.table(target).select("currency").distinct().collect()}
    missing = set(cfg.currencies) - present
    if missing:
        raise ValueError(f"FX rates missing for configured currencies: {sorted(missing)}")
    log.info("%s rebuilt: %s..%s, %d currencies", target, lo, end, len(present))
