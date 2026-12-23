# Career kit (use ONLY after you have run the pipeline and CI is green)

Replace `<…>` with numbers from your own run (`gold.pipeline_run_metrics`, job run page).

## Resume bullets
- Built an incremental medallion lakehouse on Databricks (Delta Lake, Unity Catalog, Auto Loader) for multi-currency payments, normalising 9 currencies to USD with ECB reference rates from a public API and processing <N> transactions per run with a 9-task serverless Job (dependencies, retries, schedule).
- Implemented data-quality controls in PySpark — config-driven rules with quarantine and a DQ gate, MERGE-based upserts robust to duplicates/out-of-order updates, schema-drift capture via `_rescued_data`, and SCD Type 2 customer history with point-in-time fact joins — quarantining <X>% of bad records.
- Productionised with Declarative Automation Bundles, pytest unit tests on local Spark + Delta (ANSI mode), GitHub Actions CI and liquid clustering + OPTIMIZE; served 4 finance KPIs (net settled volume, decline rate, FX revaluation, risk mix) on an AI/BI dashboard.

## LinkedIn post (5 lines)
1. Built a multi-currency payments lakehouse on Databricks Free Edition: bronze → silver → gold on Delta Lake + Unity Catalog.
2. Real ECB FX rates (Frankfurter API) + a synthetic payments generator that deliberately injects duplicates, nulls, late events and schema drift.
3. Auto Loader for incremental ingest, MERGE upserts, SCD Type 2 with point-in-time joins, DQ quarantine and a fail-fast quality gate.
4. Orchestrated as a 9-task serverless Job via Asset Bundles, with pytest + GitHub Actions CI and liquid clustering.
5. Code + architecture: github.com/Navya1212-Data/multicurrency-payments-lakehouse — feedback welcome! #DataEngineering #Databricks #DeltaLake

## 10 interview questions
1. **Why Auto Loader over `spark.read` on a folder?** It tracks processed files in a checkpoint (exactly-once file ingestion), scales to millions of files, supports schema evolution/rescue, and `availableNow` gives incremental batch semantics on serverless.
2. **How do you handle schema drift?** Bronze reads with an explicit contract schema + `rescuedDataColumn`; unknown/mistyped fields land in `_rescued_data` instead of failing or being dropped. Silver promotes known new fields (`channel`) deliberately.
3. **How is the silver MERGE idempotent?** Window-dedup per `txn_id` on `updated_at`, then `WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE` — replays and older re-sends are no-ops. The watermark advances only after a successful MERGE, so a failed run is just reprocessed.
4. **Explain your SCD2 MERGE.** Staged-updates pattern: changed rows appear twice — with the real key (expire current row) and with a NULL key (never matches → insert new version) — all in one atomic MERGE. Hash of tracked columns detects change; stale changes (`updated_at <= effective_from`) are ignored.
5. **What's a point-in-time join and why?** Fact rows join the customer version valid at `event_ts` (`effective_from <= event_ts < effective_to`), so a customer's later risk-tier change doesn't rewrite history in KPIs.
6. **How do you convert currencies with EUR-based ECB rates?** Cross rate: `amount × (USD per EUR) / (CCY per EUR)` at the transaction date; weekends/holidays forward-filled from the last published rate, flagged `is_carried_forward`.
7. **Late-arriving data?** Flagged in silver; MERGE places it correctly; gold is recomputed from silver so daily KPIs self-correct. At scale I'd MERGE only affected `txn_date`s.
8. **Liquid clustering vs partitioning — why?** Small/medium table: date partitions would create many small files. Clustering on (txn_date, currency) gives data skipping for dashboard filters, works with MERGE, and keys can change without rewrites. `OPTIMIZE` clusters incrementally.
9. **What changed because you ran on serverless/Free Edition?** No `ProcessingTime` triggers (used `availableNow`), no RDD/cache (Spark Connect), ANSI mode (used `try_cast`), restricted egress (API fallback to a real-rate seed file), relative paths unreliable (absolute repo root resolution).
10. **How would you take this to production on AWS?** S3 landing + Auto Loader file-notification mode, UC/Glue catalog, Workflows or MWAA, bundle deploys from CI with a service principal, separate dev/prod catalogs, monitoring/alerts on freshness and DQ metrics, and Redshift/Databricks SQL serving.
