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
