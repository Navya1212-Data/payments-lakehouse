"""Silver-layer transformations: cleansing, dedup, data quality, MERGE/SCD2 SQL builders.

All functions are pure DataFrame -> DataFrame (or return SQL text) so they are unit-testable
locally and run unchanged on Databricks serverless (Spark Connect, ANSI mode on).
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

CUSTOMER_TRACKED_COLS = ("full_name", "email", "country", "segment", "risk_tier")

SILVER_TXN_COLUMNS = (
    "txn_id", "customer_id", "merchant_id", "amount", "currency", "txn_type", "status",
    "payment_method", "channel", "event_ts", "txn_date", "updated_at", "is_late_arriving",
    "_bronze_ingested_at", "_source_file", "_silver_updated_at",
)

SILVER_TXN_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  txn_id STRING NOT NULL,
  customer_id STRING,
  merchant_id STRING,
  amount DECIMAL(18,2),
  currency STRING,
  txn_type STRING,
  status STRING,
  payment_method STRING,
  channel STRING,
  event_ts TIMESTAMP,
  txn_date DATE,
  updated_at TIMESTAMP,
  is_late_arriving BOOLEAN,
  _bronze_ingested_at TIMESTAMP,
  _source_file STRING,
  _silver_updated_at TIMESTAMP
) USING DELTA {cluster_clause}
"""

DIM_CUSTOMER_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  customer_sk BIGINT,
  customer_id STRING NOT NULL,
  full_name STRING,
  email STRING,
  country STRING,
  segment STRING,
  risk_tier STRING,
  attr_hash STRING,
  effective_from TIMESTAMP,
  effective_to TIMESTAMP,
  is_current BOOLEAN,
  _loaded_at TIMESTAMP
) USING DELTA {cluster_clause}
"""


def ddl(template: str, table: str, cluster_by: tuple[str, ...] = ()) -> str:
    cluster_clause = f"CLUSTER BY ({', '.join(cluster_by)})" if cluster_by else ""
    return template.format(table=table, cluster_clause=cluster_clause)


def _clean_str(col: str) -> Column:
    return F.nullif(F.trim(F.col(col)), F.lit(""))


def clean_transactions(df: DataFrame, late_arrival_days: int = 2) -> DataFrame:
    """Typed, standardised transactions from bronze. Tolerates schema drift via `_rescued_data`."""
    if "channel" in df.columns:
        channel = F.coalesce(F.col("channel"), F.get_json_object("_rescued_data", "$.channel"))
    elif "_rescued_data" in df.columns:
        channel = F.get_json_object("_rescued_data", "$.channel")
    else:
        channel = F.lit(None).cast("string")
    return (
        df.select(
            _clean_str("txn_id").alias("txn_id"),
            F.upper(_clean_str("customer_id")).alias("customer_id"),
            F.upper(_clean_str("merchant_id")).alias("merchant_id"),
            # ANSI mode is on in serverless: use try_cast so bad values become NULL (then fail DQ), not crash.
            F.expr("try_cast(trim(amount) AS DECIMAL(18,2))").alias("amount"),
            F.upper(_clean_str("currency")).alias("currency"),
            F.upper(_clean_str("txn_type")).alias("txn_type"),
            F.upper(_clean_str("status")).alias("status"),
            F.upper(_clean_str("payment_method")).alias("payment_method"),
            F.upper(F.trim(channel)).alias("channel"),
            F.expr("try_cast(event_ts AS TIMESTAMP)").alias("event_ts"),
            F.expr("try_cast(updated_at AS TIMESTAMP)").alias("updated_at"),
            F.col("_ingested_at").alias("_bronze_ingested_at"),
            F.col("_source_file"),
        )
        .withColumn("txn_date", F.to_date("event_ts"))
        .withColumn(
            "is_late_arriving",
            F.coalesce(F.datediff(F.to_date("_bronze_ingested_at"), F.col("txn_date")) > late_arrival_days,
                       F.lit(False)),
        )
    )


def dedupe_latest(df: DataFrame, keys: list[str], order_cols: list[str]) -> DataFrame:
    """Keep one row per key: the latest by order_cols (desc, nulls last). Removes exact dups too."""
    w = Window.partitionBy(*keys).orderBy(*[F.col(c).desc_nulls_last() for c in order_cols])
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


def default_dq_rules(currencies: list[str]) -> dict[str, str]:
    """Rule name -> SQL boolean expression that must be TRUE for a valid row."""
    ccy_list = ", ".join(f"'{c.upper()}'" for c in sorted(currencies))
    return {
        "txn_id_not_null": "txn_id IS NOT NULL",
        "customer_id_not_null": "customer_id IS NOT NULL",
        "amount_positive": "amount IS NOT NULL AND amount > 0",
        "currency_supported": f"currency IN ({ccy_list})",
        "event_ts_valid": "event_ts IS NOT NULL AND event_ts <= current_timestamp() + INTERVAL 1 HOUR",
        "status_known": "status IN ('SETTLED', 'AUTHORIZED', 'DECLINED', 'REVERSED')",
    }


def apply_dq_rules(df: DataFrame, rules: dict[str, str]) -> DataFrame:
    """Adds dq_failures ARRAY<STRING>. NULL rule results count as failures (coalesce to FALSE)."""
    checks = [F.when(~F.coalesce(F.expr(expr), F.lit(False)), F.lit(name)) for name, expr in rules.items()]
    return df.withColumn("dq_failures", F.filter(F.array(*checks), lambda x: x.isNotNull()))


def split_valid_invalid(df_with_dq: DataFrame) -> tuple[DataFrame, DataFrame]:
    is_valid = F.size("dq_failures") == 0
    return df_with_dq.filter(is_valid).drop("dq_failures"), df_with_dq.filter(~is_valid)


def prepare_customer_changes(df: DataFrame) -> DataFrame:
    """Normalise customer CDC rows, keep latest per customer, add attr_hash of SCD2-tracked columns."""
    cleaned = df.select(
        F.upper(_clean_str("customer_id")).alias("customer_id"),
        F.initcap(_clean_str("full_name")).alias("full_name"),
        F.lower(_clean_str("email")).alias("email"),
        F.upper(_clean_str("country")).alias("country"),
        F.upper(_clean_str("segment")).alias("segment"),
        F.upper(_clean_str("risk_tier")).alias("risk_tier"),
        F.expr("try_cast(updated_at AS TIMESTAMP)").alias("updated_at"),
        F.col("_ingested_at"),
    ).filter(F.col("customer_id").isNotNull() & F.col("updated_at").isNotNull())
    latest = dedupe_latest(cleaned, ["customer_id"], ["updated_at", "_ingested_at"])
    hash_input = F.concat_ws("||", *[F.coalesce(F.col(c), F.lit("<null>")) for c in CUSTOMER_TRACKED_COLS])
    return latest.withColumn("attr_hash", F.sha2(hash_input, 256))


def upsert_merge_sql(target: str, source_view: str, key: str = "txn_id", version_col: str = "updated_at") -> str:
    """Idempotent upsert: only newer versions overwrite (handles re-sends and out-of-order updates)."""
    return f"""
MERGE INTO {target} AS t
USING {source_view} AS s
ON t.{key} = s.{key}
WHEN MATCHED AND s.{version_col} > t.{version_col} THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""


def scd2_merge_sql(target: str, source_view: str, key: str = "customer_id") -> str:
    """SCD Type 2 in one atomic MERGE (staged-updates pattern).

    Changed rows appear twice in the staged source: once with the real merge key (to expire the
    current version) and once with a NULL merge key (never matches -> inserted as the new version).
    Out-of-order/stale changes (updated_at <= current effective_from) are ignored. Re-runs are no-ops.
    """
    cols = ", ".join(CUSTOMER_TRACKED_COLS)
    s_cols = ", ".join(f"s.{c}" for c in CUSTOMER_TRACKED_COLS)
    return f"""
MERGE INTO {target} AS t
USING (
  SELECT s.{key} AS __merge_key, s.* FROM {source_view} AS s
  UNION ALL
  SELECT CAST(NULL AS STRING) AS __merge_key, s.*
  FROM {source_view} AS s
  JOIN {target} AS cur
    ON s.{key} = cur.{key} AND cur.is_current = true
  WHERE cur.attr_hash <> s.attr_hash AND s.updated_at > cur.effective_from
) AS s
ON t.{key} = s.__merge_key AND t.is_current = true
WHEN MATCHED AND t.attr_hash <> s.attr_hash AND s.updated_at > t.effective_from THEN
  UPDATE SET t.is_current = false, t.effective_to = s.updated_at
WHEN NOT MATCHED THEN
  INSERT (customer_sk, {key}, {cols}, attr_hash, effective_from, effective_to, is_current, _loaded_at)
  VALUES (xxhash64(s.{key}, s.updated_at), s.{key}, {s_cols}, s.attr_hash, s.updated_at, NULL, true,
          current_timestamp())
"""
