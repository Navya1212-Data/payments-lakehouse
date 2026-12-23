# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Bronze — Auto Loader (cloudFiles) incremental file ingestion
# MAGIC Explicit "v1 contract" schemas + `_rescued_data`: drifted/unknown fields are never lost and
# MAGIC never break the stream. `availableNow` trigger = incremental batch (supported on serverless).

# COMMAND ----------

# MAGIC %run ./_bootstrap

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType


def _all_string(*cols: str) -> StructType:
    return StructType([StructField(c, StringType()) for c in cols])


SOURCES = {
    "transactions": ("json", _all_string("txn_id", "customer_id", "merchant_id", "amount", "currency",
                                         "txn_type", "status", "payment_method", "event_ts", "updated_at")),
    "customers": ("csv", _all_string("customer_id", "full_name", "email", "country", "segment",
                                     "risk_tier", "updated_at")),
    "merchants": ("csv", _all_string("merchant_id", "merchant_name", "mcc", "merchant_category",
                                     "merchant_country", "updated_at")),
}


def ingest(source: str, fmt: str, schema: StructType) -> int:
    target = cfg.table("bronze", f"{source}_raw")
    reader = (spark.readStream.format("cloudFiles")
              .option("cloudFiles.format", fmt)
              .option("rescuedDataColumn", "_rescued_data")
              .option("pathGlobFilter", f"*.{fmt}")
              .schema(schema))
    if fmt == "csv":
        reader = reader.option("header", "true")
    stream = (reader.load(f"{cfg.landing_root}/{source}")
              .select("*",
                      F.col("_metadata.file_path").alias("_source_file"),
                      F.col("_metadata.file_modification_time").alias("_file_modified_at"),
                      F.current_timestamp().alias("_ingested_at"),
                      F.lit(RUN_ID).alias("_job_run_id")))
    query = (stream.writeStream
             .option("checkpointLocation", f"{cfg.checkpoint_root}/bronze_{source}")
             .option("mergeSchema", "true")
             .trigger(availableNow=True)
             .toTable(target))
    query.awaitTermination()
    rows = sum(_num_input_rows(p) for p in query.recentProgress)
    log.info("Auto Loader %s -> %s: %d new rows", source, target, rows)
    return rows


def _num_input_rows(progress) -> int:
    # dict on Spark 3.5 clients, StreamingQueryProgress object on Spark 4 clients
    try:
        return int(progress["numInputRows"])
    except (TypeError, KeyError):
        return int(getattr(progress, "numInputRows", 0) or 0)


with log_step(log, "bronze_autoloader"):
    totals = {src: ingest(src, fmt, schema) for src, (fmt, schema) in SOURCES.items()}
    log.info("Bronze ingest totals: %s", totals)
