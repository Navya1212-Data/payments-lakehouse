# Databricks notebook source
# Shared bootstrap, included via `%run ./_bootstrap`: resolves repo root, loads config, logging.
import os
import sys

dbutils.widgets.text("catalog", "", "UC catalog (blank = config default)")  # noqa: F821
dbutils.widgets.text("repo_root", "", "Repo root (blank = auto-detect)")  # noqa: F821
dbutils.widgets.text("run_id", "manual", "Job run id")  # noqa: F821


def _resolve_repo_root() -> str:
    candidates = []
    explicit = dbutils.widgets.get("repo_root").strip()  # noqa: F821
    if explicit:
        candidates.append(explicit)
    try:
        nb_path = (dbutils.notebook.entry_point.getDbutils().notebook()  # noqa: F821
                   .getContext().notebookPath().get())
        candidates.append(nb_path.rsplit("/notebooks/", 1)[0])
    except Exception:  # context API can be restricted; fall back to CWD
        pass
    cwd = os.getcwd()
    candidates.append(os.path.dirname(cwd) if os.path.basename(cwd) == "notebooks" else cwd)
    for cand in candidates:
        for path in (cand, "/Workspace" + cand):
            if os.path.exists(os.path.join(path, "conf", "config.json")):
                return path
    raise FileNotFoundError(f"conf/config.json not found. Tried: {candidates}. Set the 'repo_root' widget.")


REPO_ROOT = _resolve_repo_root()
_src = os.path.join(REPO_ROOT, "src")
if _src not in sys.path:
    sys.path.insert(0, _src)

from payments_lakehouse.config import load_config  # noqa: E402
from payments_lakehouse.log import get_logger, log_step  # noqa: E402,F401

cfg = load_config(os.path.join(REPO_ROOT, "conf", "config.json"),
                  catalog_override=dbutils.widgets.get("catalog"))  # noqa: F821
RUN_ID = dbutils.widgets.get("run_id") or "manual"  # noqa: F821
log = get_logger()
log.info("repo_root=%s catalog=%s run_id=%s", REPO_ROOT, cfg.catalog, RUN_ID)

# COMMAND ----------

# Incremental-processing helpers (high-watermark on bronze `_ingested_at`).
# Watermarks are stored/compared as Spark-formatted strings to avoid Python<->Spark timezone drift.
# The watermark is advanced only AFTER a successful MERGE, so a failed run is simply reprocessed
# (MERGE is idempotent) -> effectively exactly-once.
from pyspark.sql import functions as F  # noqa: E402

WATERMARK_TABLE = cfg.table("silver", "_watermarks")


def get_watermark(pipeline: str):
    return spark.sql(  # noqa: F821
        f"SELECT CAST(max(high_watermark) AS STRING) FROM {WATERMARK_TABLE} WHERE pipeline = '{pipeline}'"
    ).first()[0]


def set_watermark(pipeline: str, value: str) -> None:
    spark.sql(f"""
        MERGE INTO {WATERMARK_TABLE} t
        USING (SELECT '{pipeline}' AS pipeline, CAST('{value}' AS TIMESTAMP) AS hw) s
        ON t.pipeline = s.pipeline
        WHEN MATCHED THEN UPDATE SET high_watermark = s.hw, updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (pipeline, high_watermark, updated_at)
          VALUES (s.pipeline, s.hw, current_timestamp())""")


def read_incremental(table: str, pipeline: str):
    """Returns (new_rows_df, new_high_watermark_or_None)."""
    df = spark.table(table)  # noqa: F821
    hwm = get_watermark(pipeline)
    if hwm:
        df = df.filter(F.col("_ingested_at") > F.expr(f"CAST('{hwm}' AS TIMESTAMP)"))
    new_hwm = df.agg(F.max("_ingested_at").cast("string")).first()[0]
    if new_hwm:
        df = df.filter(F.col("_ingested_at") <= F.expr(f"CAST('{new_hwm}' AS TIMESTAMP)"))
    log.info("%s: watermark %s -> %s", pipeline, hwm, new_hwm)
    return df, new_hwm
