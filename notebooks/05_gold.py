# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Gold — star schema (fact_payments + dims) and business KPIs
# MAGIC Full rebuild from silver each run (small data, always correct for late-arriving rows).
# MAGIC `fact_payments` uses **liquid clustering** on (txn_date, currency).

# COMMAND ----------

# MAGIC %run ./_bootstrap

# COMMAND ----------

from payments_lakehouse.fx import convert_to_reporting


def S(name: str) -> str:
    return cfg.table("silver", name)


def G(name: str) -> str:
    return cfg.table("gold", name)


REP = cfg.reporting_currency

# COMMAND ----------

with log_step(log, "gold_dimensions"):
    (spark.createDataFrame([(k, v, k == REP) for k, v in cfg.currencies.items()],
                           "currency_code STRING, currency_name STRING, is_reporting_currency BOOLEAN")
     .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(G("dim_currency")))

    spark.sql(f"""
      CREATE OR REPLACE TABLE {G('dim_merchant')} AS
      SELECT xxhash64(merchant_id) AS merchant_sk, merchant_id, merchant_name, mcc, merchant_category,
             merchant_country, updated_at
      FROM {S('merchants')}""")

    # Gold customer dim exposes hashed email only (PII minimisation); keeps full SCD2 history.
    spark.sql(f"""
      CREATE OR REPLACE TABLE {G('dim_customer')} AS
      SELECT customer_sk, customer_id, full_name, sha2(email, 256) AS email_hash, country, segment,
             risk_tier, effective_from, effective_to, is_current
      FROM {S('dim_customer_scd2')}""")

    spark.sql(f"""
      CREATE OR REPLACE TABLE {G('dim_date')} AS
      SELECT CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key, d AS date, year(d) AS year,
             quarter(d) AS quarter, month(d) AS month, date_format(d, 'MMM') AS month_name,
             dayofweek(d) AS day_of_week, date_format(d, 'EEE') AS day_name,
             dayofweek(d) IN (1, 7) AS is_weekend
      FROM (SELECT explode(sequence(lo, hi)) AS d
            FROM (SELECT min(txn_date) AS lo, greatest(max(txn_date), current_date()) AS hi
                  FROM {S('transactions')}))""")

# COMMAND ----------

with log_step(log, "gold_fact_payments"):
    convert_to_reporting(spark.table(S("transactions")), spark.table(S("fx_rates_daily")), REP) \
        .createOrReplaceTempView("txn_fx")

    # Point-in-time (as-of) join: each payment gets the customer version valid at event time.
    spark.sql(f"""
      CREATE OR REPLACE TABLE {G('fact_payments')}
      CLUSTER BY (txn_date, currency)
      AS
      SELECT
        t.txn_id,
        CAST(date_format(t.txn_date, 'yyyyMMdd') AS INT) AS date_key,
        COALESCE(c.customer_sk, -1) AS customer_sk,
        COALESCE(m.merchant_sk, -1) AS merchant_sk,
        t.customer_id, t.merchant_id, t.txn_date, t.event_ts, t.currency, t.txn_type, t.status,
        t.payment_method, t.channel,
        t.amount,
        CASE WHEN t.txn_type = 'REFUND' THEN -t.amount ELSE t.amount END AS signed_amount,
        t.amount_usd,
        CASE WHEN t.txn_type = 'REFUND' THEN -t.amount_usd ELSE t.amount_usd END AS signed_amount_usd,
        t.fx_rate_to_usd, t.fx_rate_date,
        COALESCE(t.fx_rate_date < t.txn_date, false) AS fx_rate_carried_forward,
        t.is_late_arriving,
        current_timestamp() AS _gold_loaded_at
      FROM txn_fx t
      LEFT JOIN {S('dim_customer_scd2')} c
        ON t.customer_id = c.customer_id
       AND t.event_ts >= c.effective_from
       AND (c.effective_to IS NULL OR t.event_ts < c.effective_to)
      LEFT JOIN {G('dim_merchant')} m ON t.merchant_id = m.merchant_id""")
    log.info("fact_payments rows=%d", spark.table(G("fact_payments")).count())

# COMMAND ----------

with log_step(log, "gold_kpis"):
    fact = G("fact_payments")

    # KPI 1: daily settled payment volume (USD), refunds, net, average ticket
    spark.sql(f"""
      CREATE OR REPLACE TABLE {G('kpi_daily_payment_volume')} AS
      SELECT txn_date, currency,
             count(*) AS txn_count,
             count_if(status = 'SETTLED') AS settled_count,
             round(sum(CASE WHEN status = 'SETTLED' AND txn_type <> 'REFUND' THEN amount_usd END), 2)
               AS gross_settled_usd,
             round(sum(CASE WHEN status = 'SETTLED' AND txn_type = 'REFUND' THEN amount_usd END), 2)
               AS refunds_usd,
             round(sum(CASE WHEN status = 'SETTLED' THEN signed_amount_usd END), 2) AS net_settled_usd,
             round(avg(CASE WHEN status = 'SETTLED' AND txn_type <> 'REFUND' THEN amount_usd END), 2)
               AS avg_ticket_usd
      FROM {fact} GROUP BY txn_date, currency""")

    # KPI 2: authorization decline rate by payment method
    spark.sql(f"""
      CREATE OR REPLACE TABLE {G('kpi_decline_rate')} AS
      SELECT txn_date, payment_method,
             count(*) AS attempts,
             count_if(status = 'DECLINED') AS declines,
             round(100.0 * count_if(status = 'DECLINED') / count(*), 2) AS decline_rate_pct
      FROM {fact} WHERE txn_type <> 'REFUND'
      GROUP BY txn_date, payment_method""")

    # KPI 3: FX revaluation - non-USD settled volume at booking-date rate vs latest (spot) rate
    spark.sql(f"""
      CREATE OR REPLACE TABLE {G('kpi_fx_revaluation')} AS
      WITH last_day AS (SELECT max(rate_date) AS d FROM {S('fx_rates_daily')}),
      spot AS (
        SELECT c.currency, u.rate_per_base / c.rate_per_base AS spot_rate_to_usd
        FROM {S('fx_rates_daily')} c
        JOIN {S('fx_rates_daily')} u ON u.rate_date = c.rate_date AND u.currency = '{REP}'
        JOIN last_day ON c.rate_date = last_day.d)
      SELECT CAST(date_trunc('MONTH', f.txn_date) AS DATE) AS month, f.currency,
             round(sum(f.signed_amount), 2) AS net_amount_local,
             round(sum(f.signed_amount_usd), 2) AS net_usd_at_booking_rate,
             round(sum(f.signed_amount * s.spot_rate_to_usd), 2) AS net_usd_at_spot_rate,
             round(sum(f.signed_amount * s.spot_rate_to_usd) - sum(f.signed_amount_usd), 2)
               AS fx_revaluation_usd
      FROM {fact} f JOIN spot s ON f.currency = s.currency
      WHERE f.status = 'SETTLED' AND f.currency <> '{REP}'
      GROUP BY 1, 2""")

    # KPI 4: segment x risk-tier mix using point-in-time (SCD2) customer attributes
    spark.sql(f"""
      CREATE OR REPLACE TABLE {G('kpi_segment_risk_mix')} AS
      SELECT CAST(date_trunc('MONTH', f.txn_date) AS DATE) AS month,
             COALESCE(c.segment, 'UNKNOWN') AS segment,
             COALESCE(c.risk_tier, 'UNKNOWN') AS risk_tier,
             count(DISTINCT f.customer_id) AS active_customers,
             round(sum(CASE WHEN f.status = 'SETTLED' THEN f.signed_amount_usd END), 2) AS net_settled_usd,
             round(100.0 * count_if(f.txn_type = 'REFUND') / count(*), 2) AS refund_rate_pct,
             round(100.0 * count_if(f.status = 'DECLINED') / count(*), 2) AS decline_rate_pct
      FROM {fact} f LEFT JOIN {G('dim_customer')} c ON f.customer_sk = c.customer_sk
      GROUP BY 1, 2, 3""")
    log.info("KPI tables rebuilt")
