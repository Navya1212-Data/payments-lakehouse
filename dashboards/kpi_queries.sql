-- AI/BI Dashboard datasets (Databricks SQL, Serverless Starter Warehouse).
-- Replace `workspace` if you changed the catalog in conf/config.json.

-- 1. KPI counters: net settled volume (USD), transactions, avg ticket, decline rate (last 30 days)
SELECT
  round(sum(CASE WHEN status = 'SETTLED' THEN signed_amount_usd END), 2)                AS net_settled_usd,
  count(*)                                                                              AS transactions,
  round(avg(CASE WHEN status = 'SETTLED' AND txn_type <> 'REFUND' THEN amount_usd END), 2) AS avg_ticket_usd,
  round(100.0 * count_if(status = 'DECLINED') / count(*), 2)                            AS decline_rate_pct
FROM workspace.payments_gold.fact_payments
WHERE txn_date >= current_date() - INTERVAL 30 DAYS;

-- 2. Line chart: daily net settled volume in USD by currency
SELECT txn_date, currency, net_settled_usd
FROM workspace.payments_gold.kpi_daily_payment_volume
ORDER BY txn_date;
-- 3. Bar chart: decline rate % by payment method (last 30 days)
SELECT payment_method,
       round(100.0 * sum(declines) / sum(attempts), 2) AS decline_rate_pct
FROM workspace.payments_gold.kpi_decline_rate
WHERE txn_date >= current_date() - INTERVAL 30 DAYS
GROUP BY payment_method
ORDER BY decline_rate_pct DESC;

-- 4. Table / bar: FX revaluation impact (booking-date rate vs latest ECB rate)
SELECT month, currency, net_amount_local, net_usd_at_booking_rate, net_usd_at_spot_rate, fx_revaluation_usd
FROM workspace.payments_gold.kpi_fx_revaluation
ORDER BY month DESC, abs(fx_revaluation_usd) DESC;

-- 5. Heatmap: segment x risk tier (point-in-time SCD2 attributes)
SELECT segment, risk_tier, sum(net_settled_usd) AS net_settled_usd, avg(refund_rate_pct) AS refund_rate_pct
FROM workspace.payments_gold.kpi_segment_risk_mix
GROUP BY segment, risk_tier;

-- 6. Top 10 merchants by net settled USD
SELECT m.merchant_name, m.merchant_category, round(sum(f.signed_amount_usd), 2) AS net_settled_usd
FROM workspace.payments_gold.fact_payments f
JOIN workspace.payments_gold.dim_merchant m ON f.merchant_sk = m.merchant_sk
WHERE f.status = 'SETTLED'
GROUP BY ALL
ORDER BY net_settled_usd DESC
LIMIT 10;

-- 7. Pipeline health: data quality trend per run
SELECT run_ts, bronze_rows, silver_rows, quarantined_rows, quarantine_pct, schema_drift_rows,
       late_arriving_rows, fx_unconverted_rows
FROM workspace.payments_gold.pipeline_run_metrics
ORDER BY run_ts;

-- 8. DQ rule failures
SELECT dq_date, failed_rule, failed_rows
FROM workspace.payments_gold.dq_rule_failures
ORDER BY dq_date DESC, failed_rows DESC;

