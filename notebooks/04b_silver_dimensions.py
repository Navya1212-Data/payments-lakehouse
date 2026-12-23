# Databricks notebook source
# MAGIC %md
# MAGIC # 04b · Silver — dimensions: customers (SCD Type 2 via MERGE), merchants (SCD Type 1)

# COMMAND ----------

# MAGIC %run ./_bootstrap

# COMMAND ----------

from payments_lakehouse.transforms import dedupe_latest, prepare_customer_changes, scd2_merge_sql

dim_customer = cfg.table("silver", "dim_customer_scd2")

with log_step(log, "silver_customers_scd2"):
    src, new_hwm = read_incremental(cfg.table("bronze", "customers_raw"), "customers")
    if new_hwm is None:
        log.info("No new customer changes.")
    else:
        prepare_customer_changes(src).createOrReplaceTempView("customer_changes")
        metrics = spark.sql(scd2_merge_sql(dim_customer, "customer_changes")).collect()
        set_watermark("customers", new_hwm)
        total, current = spark.sql(
            f"SELECT count(*), count_if(is_current) FROM {dim_customer}").first()
        log.info("SCD2 merge %s | rows=%d current=%d history=%d",
                 [m.asDict() for m in metrics], total, current, total - current)

# COMMAND ----------

with log_step(log, "silver_merchants_scd1"):
    merchants = spark.table(cfg.table("bronze", "merchants_raw")).select(
        F.upper(F.trim("merchant_id")).alias("merchant_id"),
        F.trim("merchant_name").alias("merchant_name"),
        F.trim("mcc").alias("mcc"),
        F.initcap(F.trim("merchant_category")).alias("merchant_category"),
        F.upper(F.trim("merchant_country")).alias("merchant_country"),
        F.expr("try_cast(updated_at AS TIMESTAMP)").alias("updated_at"),
        "_ingested_at",
    ).filter(F.col("merchant_id").isNotNull())
    latest = dedupe_latest(merchants, ["merchant_id"], ["updated_at", "_ingested_at"]).drop("_ingested_at")
    latest.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(cfg.table("silver", "merchants"))
    log.info("silver.merchants rebuilt (SCD1)")
