# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Generate synthetic payments into the landing volume
# MAGIC Batch 1 = 90-day backfill. Later batches = last 24h + late arrivals, CDC customer changes,
# MAGIC and schema drift (new `channel` field, `amount` as string) from batch 2 onward.

# COMMAND ----------

# MAGIC %run ./_bootstrap

# COMMAND ----------

from payments_lakehouse.generator import run_batch

with log_step(log, "generate_batch"):
    summary = run_batch(cfg.landing_root, cfg.generator)
    log.info("Generated: %s", summary)
