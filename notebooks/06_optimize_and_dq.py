# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · OPTIMIZE (liquid clustering) + data-quality report / gate

# COMMAND ----------

# MAGIC %run ./_bootstrap

# COMMAND ----------

from datetime import datetime, timezone

B, S, G = (lambda n: cfg.table("bronze", n)), (lambda n: cfg.table("silver", n)), (lambda n: cfg.table("gold", n))

with log_step(log, "optimize"):
    for table in (G("fact_payments"), S("transactions"), S("dim_customer_scd2")):
        spark.sql(f"OPTIMIZE {table}")
        d = spark.sql(f"DESCRIBE DETAIL {table}").select("numFiles", "sizeInBytes", "clusteringColumns").first()
        log.info("OPTIMIZE %s -> files=%s bytes=%s clustering=%s", table, d[0], d[1], d[2])

# COMMAND ----------

with log_step(log, "dq_report"):
    quarantine_exists = spark.catalog.tableExists(S("transactions_quarantine"))
    m = spark.sql(f"""
      SELECT
        (SELECT count(*) FROM {B('transactions_raw')}) AS bronze_rows,
        (SELECT count_if(_rescued_data IS NOT NULL) FROM {B('transactions_raw')}) AS schema_drift_rows,
        (SELECT count(*) FROM {S('transactions')}) AS silver_rows,
        (SELECT count_if(is_late_arriving) FROM {S('transactions')}) AS late_arriving_rows,
        (SELECT count_if(amount_usd IS NULL) FROM {G('fact_payments')}) AS fx_unconverted_rows,
        (SELECT count_if(customer_sk = -1) FROM {G('fact_payments')}) AS unmatched_customer_rows
    """).first().asDict()
    m["quarantined_rows"] = spark.table(S("transactions_quarantine")).count() if quarantine_exists else 0
    m["quarantine_pct"] = round(100.0 * m["quarantined_rows"] / max(m["bronze_rows"], 1), 2)
    m["run_id"], m["run_ts"] = RUN_ID, datetime.now(timezone.utc).replace(tzinfo=None)
    log.info("DQ metrics: %s", m)

    (spark.createDataFrame([m])
     .write.mode("append").option("mergeSchema", "true").saveAsTable(G("pipeline_run_metrics")))

    if quarantine_exists:
        spark.sql(f"""
          CREATE OR REPLACE TABLE {G('dq_rule_failures')} AS
          SELECT CAST(_quarantined_at AS DATE) AS dq_date, failed_rule, count(*) AS failed_rows
          FROM (SELECT _quarantined_at, explode(dq_failures) AS failed_rule FROM {S('transactions_quarantine')})
          GROUP BY 1, 2""")

    if m["quarantine_pct"] > float(cfg.dq["max_quarantine_pct"]):
        raise RuntimeError(f"DQ gate failed: quarantine {m['quarantine_pct']}% > {cfg.dq['max_quarantine_pct']}%")
    log.info("DQ gate passed")
