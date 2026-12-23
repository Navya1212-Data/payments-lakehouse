# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup — schemas, volumes, silver tables (idempotent)

# COMMAND ----------

# MAGIC %run ./_bootstrap

# COMMAND ----------

from payments_lakehouse.transforms import DIM_CUSTOMER_DDL, SILVER_TXN_DDL, ddl

with log_step(log, "setup"):
    for layer in ("landing", "bronze", "silver", "gold"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.schema(layer)} COMMENT 'payments lakehouse - {layer}'")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {cfg.schema('landing')}.{cfg.landing_volume}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {cfg.schema('bronze')}.{cfg.checkpoint_volume}")

    # Silver contracts are explicit DDL; liquid clustering on the columns we filter/join by.
    spark.sql(ddl(SILVER_TXN_DDL, cfg.table("silver", "transactions"), ("txn_date", "currency")))
    spark.sql(ddl(DIM_CUSTOMER_DDL, cfg.table("silver", "dim_customer_scd2"), ("customer_id",)))
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {cfg.table('silver', '_watermarks')}
        (pipeline STRING, high_watermark TIMESTAMP, updated_at TIMESTAMP)""")

    for sub in ("transactions", "customers", "merchants", "fx"):
        os.makedirs(f"{cfg.landing_root}/{sub}", exist_ok=True)
    log.info("Landing root: %s | checkpoints: %s", cfg.landing_root, cfg.checkpoint_root)
