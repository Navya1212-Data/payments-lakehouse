# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze — FX rates from the Frankfurter API (ECB reference rates)
# MAGIC Incremental (from last loaded date minus a revision window). If the API is unreachable
# MAGIC (Free Edition restricts outbound internet to trusted domains), falls back to the committed
# MAGIC real-ECB seed file so the pipeline still runs end to end. `_source_system` records which one.

# COMMAND ----------

# MAGIC %run ./_bootstrap

# COMMAND ----------

import json
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DoubleType, StringType, StructField, StructType

from payments_lakehouse.fx import build_fx_url, fetch_json, parse_frankfurter_v2

fx_cfg = cfg.fx
target = cfg.table("bronze", "fx_rates_raw")
quotes = sorted(c for c in cfg.currencies if c != fx_cfg["base"])
today = date.today()

with log_step(log, "fx_ingest"):
    start = today - timedelta(days=int(fx_cfg["lookback_days"]))
    if spark.catalog.tableExists(target):
        last = spark.table(target).agg(F.max("rate_date")).first()[0]
        if last:
            start = max(start, last - timedelta(days=int(fx_cfg["revision_days"])))
    url = build_fx_url(fx_cfg["api_url"], start, today, fx_cfg["base"], quotes)

    try:
        payload = fetch_json(url, int(fx_cfg["timeout_seconds"]), int(fx_cfg["max_retries"]))
        source_system = "frankfurter_api"
    except Exception as exc:
        log.warning("FX API unavailable (%s). Falling back to seed file.", exc)
        with open(os.path.join(REPO_ROOT, fx_cfg["seed_file"]), encoding="utf-8") as fh:
            payload = json.load(fh)
        source_system, url = "seed_file", fx_cfg["seed_file"]

    rows = parse_frankfurter_v2(payload, allowed_quotes=set(quotes))
    if not rows:
        raise ValueError(f"No FX rows parsed from {source_system} ({url})")

    # Keep the raw payload in the landing zone for replay/audit.
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    with open(f"{cfg.landing_root}/fx/fx_{source_system}_{stamp}.json", "w", encoding="utf-8") as fh:
        json.dump(payload, fh)

    schema = StructType([
        StructField("rate_date", DateType()), StructField("base", StringType()),
        StructField("quote", StringType()), StructField("rate", DoubleType()),
    ])
    df = (spark.createDataFrame(rows, schema)
          .withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source_system", F.lit(source_system))
          .withColumn("_request_url", F.lit(url))
          .withColumn("_job_run_id", F.lit(RUN_ID)))
    df.write.mode("append").option("mergeSchema", "true").saveAsTable(target)
    log.info("Appended %d FX rows to %s from %s (%s..%s)", len(rows), target, source_system,
             min(r["rate_date"] for r in rows), max(r["rate_date"] for r in rows))
