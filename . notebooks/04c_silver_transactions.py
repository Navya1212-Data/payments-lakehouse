# Databricks notebook source
# MAGIC %md
# MAGIC # 04c · Silver — transactions: cleanse → DQ (quarantine) → dedup → MERGE upsert

# COMMAND ----------

# MAGIC %run ./_bootstrap

# COMMAND ----------

from payments_lakehouse.transforms import (
    SILVER_TXN_COLUMNS,
    apply_dq_rules,
    clean_transactions,
    dedupe_latest,
    default_dq_rules,
    split_valid_invalid,
    upsert_merge_sql,
)

target = cfg.table("silver", "transactions")
quarantine = cfg.table("silver", "transactions_quarantine")

with log_step(log, "silver_transactions"):
    src, new_hwm = read_incremental(cfg.table("bronze", "transactions_raw"), "transactions")
    if new_hwm is None:
        log.info("No new transactions.")
    else:
        checked = apply_dq_rules(clean_transactions(src, int(cfg.dq["late_arrival_days"])),
                                 default_dq_rules(list(cfg.currencies)))
        valid, invalid = split_valid_invalid(checked)

        # Within-batch dedup (exact re-sends + status updates); MERGE handles cross-batch versions.
        updates = (dedupe_latest(valid, ["txn_id"], ["updated_at", "_bronze_ingested_at"])
                   .withColumn("_silver_updated_at", F.current_timestamp())
                   .select(*SILVER_TXN_COLUMNS))
        updates.createOrReplaceTempView("txn_updates")
        merge_metrics = spark.sql(upsert_merge_sql(target, "txn_updates")).collect()

        (invalid.withColumn("_quarantined_at", F.current_timestamp())
         .withColumn("_job_run_id", F.lit(RUN_ID))
         .write.mode("append").option("mergeSchema", "true").saveAsTable(quarantine))

        set_watermark("transactions", new_hwm)
        counts = {r["is_valid"]: r["count"] for r in
                  checked.groupBy((F.size("dq_failures") == 0).alias("is_valid")).count().collect()}
        log.info("valid=%d quarantined=%d merge=%s", counts.get(True, 0), counts.get(False, 0),
                 [m.asDict() for m in merge_metrics])
