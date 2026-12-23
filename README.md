# Multi-Currency Payments Lakehouse (Databricks · Delta Lake · Unity Catalog)

End-to-end, incremental **medallion lakehouse** for a cross-border payments business: card/bank/wallet
payments in 9 currencies are ingested with **Auto Loader**, joined to **real ECB FX reference rates**
(Frankfurter API), cleansed with data-quality quarantine, upserted with **MERGE**, versioned with
**SCD Type 2**, and served as a **star schema + KPIs** to an AI/BI dashboard — orchestrated by a
**Databricks Job** deployed with a **Declarative Automation Bundle** (formerly Asset Bundles), tested in **GitHub Actions**.

> **Why this domain:** every bank/fintech must report multi-currency payment volumes in one reporting
> currency with auditable FX rates — it exercises incremental ingestion, CDC, SCD2 and data quality in one realistic use case.

## Problem statement
Payments arrive as JSON files from many channels in local currencies, with duplicates, out-of-order
status updates, late events, bad values and schema changes. Finance needs trustworthy daily
**USD-normalised** volumes, decline rates, FX revaluation exposure and customer-risk mix — with history
of customer attribute changes (point-in-time correct) and a full audit trail.

## Architecture
```mermaid
flowchart LR
  subgraph Sources
    A[Frankfurter API<br/>ECB FX rates] 
    S[(Seed file<br/>real ECB rates)]
    G[Python generator<br/>payments + customer CDC<br/>dups / nulls / late / drift]
  end
  subgraph Landing["UC Volume /Volumes/.../raw"]
    LJ[transactions/*.json]
    LC[customers/*.csv]
    LM[merchants/*.csv]
  end
  subgraph Bronze["Bronze (Delta, append-only + audit cols)"]
    BF[fx_rates_raw]
    BT[transactions_raw]
    BC[customers_raw]
    BM[merchants_raw]
  end
  subgraph Silver["Silver (cleansed, conformed)"]
    SF[fx_rates_daily<br/>gap-free calendar]
    ST[transactions<br/>MERGE upsert]
    SQ[transactions_quarantine]
    SC[dim_customer_scd2]
    SM[merchants SCD1]
  end
  subgraph Gold["Gold (star schema + KPIs)"]
    F[fact_payments<br/>liquid clustered]
    D[dim_customer / dim_merchant<br/>dim_date / dim_currency]
    K[kpi_* tables<br/>pipeline_run_metrics]
  end
  A -- urllib + retries --> BF
  S -. fallback .-> BF
  G --> LJ
  G --> LC
  G --> LM
  LJ -- Auto Loader --> BT
  LC -- Auto Loader --> BC
  LM -- Auto Loader --> BM
  BF --> SF
  BT -- DQ rules --> ST
  BT -- failed rules --> SQ
  BC -- MERGE SCD2 --> SC
  BM --> SM
  SF --> F
  ST --> F
  SC --> D
  SM --> D
  D --> F
  F --> K
  K --> DB[AI/BI Dashboard]
```

**Job DAG** (serverless, retries, daily 06:00 UTC schedule):
`setup → {bronze_fx_api, generate_synthetic_data} → bronze_autoloader → {silver_fx, silver_dimensions, silver_transactions} → gold → optimize_and_dq`

## Tech stack
Databricks Free Edition (serverless) · PySpark · Spark SQL · Delta Lake · Unity Catalog (schemas, managed
volumes) · Auto Loader (`cloudFiles`) · MERGE INTO · Liquid clustering · Lakeflow Jobs · Declarative
Automation Bundles · AI/BI Dashboards · pytest + local Spark/Delta · ruff · GitHub Actions.

## Data model (gold)
| Table | Grain | Notes |
|---|---|---|
| `fact_payments` | 1 row per transaction (latest version) | `amount`, `amount_usd`, `signed_amount_usd`, `fx_rate_to_usd`, `fx_rate_date`, `is_late_arriving`; `CLUSTER BY (txn_date, currency)` |
| `dim_customer` | 1 row per customer **version** (SCD2) | `effective_from/to`, `is_current`, `email_hash` (PII minimised); fact joins **as-of event time** |
| `dim_merchant` | 1 row per merchant (SCD1) | MCC, category, country |
| `dim_date`, `dim_currency` | day / currency | conformed dims |
| `kpi_daily_payment_volume` | day × currency | gross, refunds, net settled USD, avg ticket |
| `kpi_decline_rate` | day × payment method | authorization decline % |
| `kpi_fx_revaluation` | month × currency | booking-date vs latest ECB rate → FX exposure (USD) |
| `kpi_segment_risk_mix` | month × segment × risk tier | point-in-time customer attributes |
| `pipeline_run_metrics`, `dq_rule_failures` | run / day × rule | observability & DQ trend |

## Data issues handled (by design)
| Issue (injected by generator) | Where | How |
|---|---|---|
| Exact duplicates, status-update re-sends, out-of-order versions | Silver | window dedup on `updated_at` + `MERGE ... WHEN MATCHED AND s.updated_at > t.updated_at` |
| NULL keys/amounts, invalid amounts (`N/A`, `12,50`, ≤0), unknown currencies | Silver | `try_cast` (ANSI-safe) + config rules → `dq_failures` array → quarantine table + DQ gate |
| Case/whitespace noise (`" usd "`, `" de "`) | Silver | standardisation before DQ (rows are rescued, not dropped) |
| Late-arriving events (3–20 days) | Silver/Gold | `is_late_arriving` flag; gold rebuilt from silver so history is corrected |
| Schema drift (new `channel`, `amount` number→string) | Bronze/Silver | explicit bronze contract + `_rescued_data`; silver extracts `channel` |
| Weekend/holiday FX gaps, ECB revisions | Silver | calendar + forward-fill (`is_carried_forward`), newest publication wins |
| Customer attribute changes | Silver | SCD2 single atomic MERGE (staged-updates pattern), idempotent, ignores stale changes |

## Repo structure
```
├── databricks.yml                 # bundle: variables, dev/prod targets
├── resources/payments_job.yml     # job: 9 tasks, dependencies, retries, schedule, params
├── conf/config.json               # catalog/schemas/volumes, FX + generator + DQ settings
├── src/payments_lakehouse/        # tested library code
│   ├── config.py  log.py  generator.py  fx.py  transforms.py
├── notebooks/                     # thin orchestration notebooks (run on serverless)
│   ├── _bootstrap.py  00_setup.py  01_ingest_fx_api.py  02_generate_synthetic_data.py
│   ├── 03_bronze_autoloader.py  04a_silver_fx.py  04b_silver_dimensions.py
│   └── 04c_silver_transactions.py  05_gold.py  06_optimize_and_dq.py
├── data/seed/fx_rates_ecb_seed.json   # real ECB rates (Jun–Oct 2026) - API fallback
├── dashboards/kpi_queries.sql     # AI/BI dashboard datasets
├── tests/                         # pytest (local Spark + Delta, ANSI on)
├── .github/workflows/ci.yml       # lint + tests
├── .devcontainer/                 # GitHub Codespaces: Python 3.11 + Java 17 + test deps
└── docs/CAREER_KIT.md             # resume bullets, LinkedIn post, interview Q&A
```

## Run tests locally in GitHub Codespaces (no install)
1. Repo page → **Code → Codespaces → Create codespace on main** (wait for `pip install` to finish).
2. Terminal: `ruff check . && pytest -v`
3. Generate sample data (optional): `PYTHONPATH=src python -c "import json; from payments_lakehouse.generator import run_batch; print(run_batch('local_landing', json.load(open('conf/config.json'))['generator']))"`
4. Stop the codespace when done (**Codespaces → ⋯ → Stop**) to save free hours.

## How to run on Databricks Free Edition (click by click)

**A. Push to GitHub (Windows, Git installed)**
1. github.com → **New repository** → name `multicurrency-payments-lakehouse` → Public → **Create** (no README).
2. In this folder:
   ```powershell
   git init -b main; git add .; git commit -m "Initial commit: multi-currency payments lakehouse"
   git remote add origin https://github.com/Navya1212-Data/multicurrency-payments-lakehouse.git
   git push -u origin main
   ```
3. GitHub → **Actions** tab → confirm the `ci` workflow is green (fix anything it reports before showcasing).

**B. Workspace + Git folder**
1. Sign up at https://login.databricks.com/?intent=CE_SIGN_UP (Google, Microsoft or email).
2. Left sidebar **Catalog** → confirm a catalog named **`workspace`** exists. If yours differs, change
   `"catalog"` in `conf/config.json` **and** `variables.catalog.default` in `databricks.yml`.
3. (Only needed to push from Databricks) avatar (top-right) → **Settings** → **Linked accounts** → **Add Git credential** → GitHub → link.
4. Sidebar **Workspace** → **Home** → **Create** → **Git folder** → URL
   `https://github.com/Navya1212-Data/multicurrency-payments-lakehouse.git` → **Create Git folder**.

**C. Smoke test (2 min)**
1. Open `notebooks/00_setup` → compute selector → **Serverless** → **Run all**.
2. Open `notebooks/01_ingest_fx_api` → **Run all**. Log shows `frankfurter_api` (API reachable) or
   `seed_file` (Free Edition egress blocked the domain → real ECB seed used). Both are valid.

**D. Deploy and run the job via the bundle**
1. In the Git folder open `databricks.yml` → click the **Deployments** (rocket) icon → target **dev** → **Deploy** → confirm.
2. In **Bundle resources**, click ▶ next to `payments_lakehouse_job` (or **Jobs & Pipelines** → `[dev <you>] payments-lakehouse-medallion` → **Run now**).
3. Run it **2–3 times**: batch 1 = 90-day backfill; batch 2+ adds schema drift, late events and SCD2 changes.
4. Schedule: dev mode pauses it (by design). Deploy target **prod** for the daily schedule, or toggle
   it in the job UI. Keep runs few — Free Edition has a daily compute quota.

*Fallback if the bundle UI is unavailable:* **Jobs & Pipelines → Create → Job**, add notebook tasks exactly as in
`resources/payments_job.yml` (compute = Serverless), job parameters `catalog=workspace`, `repo_root=` (blank → auto-detect).

**E. Dashboard**
1. Sidebar **Dashboards** → **Create dashboard** → **Data** tab → **Create from SQL** → paste each query from
   `dashboards/kpi_queries.sql` (one dataset each) → warehouse **Serverless Starter Warehouse**.
2. **Canvas** tab → add visualizations (counters, line, bar, heatmap, table) → **Publish**.
3. Save screenshots into `docs/images/` and reference them below.

## Sample results (add after you run it)
| Screenshot | File |
|---|---|
| Job DAG run (all green) | `docs/images/job_run.png` *(placeholder)* |
| Dashboard | `docs/images/dashboard.png` *(placeholder)* |
| SCD2 history for one customer | `docs/images/scd2.png` *(placeholder)* |
| `pipeline_run_metrics` (drift/late/quarantine counts) | `docs/images/dq_metrics.png` *(placeholder)* |

## Performance & tuning
- **Liquid clustering instead of partitioning** on `fact_payments (txn_date, currency)` and `silver.transactions`.
  Data volume is small/medium; `PARTITIONED BY txn_date` would create one tiny file set per day
  (small-file problem, poor skipping). Liquid clustering gives data skipping for the dashboard's date/currency
  filters, works with MERGE, and keys can be changed later without rewriting the table.
- `OPTIMIZE` runs at the end of every job (incrementally clusters new data); `DESCRIBE DETAIL` logs file counts.
- Small dims are full-refreshed (cheap, simple); the large fact path is incremental up to silver
  (watermark + MERGE). Production next step: incremental gold MERGE on affected `txn_date`s only.
- Serverless specifics respected: `availableNow` trigger, no `cache()`/RDDs, `try_cast` for ANSI mode.

## Engineering quality
- **Config-driven**: catalog/schemas/volumes/rules in `conf/config.json`; catalog overridable per job/target.
- **Idempotent & restartable**: Auto Loader checkpoints; silver watermark advanced only after a successful MERGE; SCD2/upsert re-runs are no-ops (unit-tested).
- **Logging & error handling**: structured logs with step timings; API retries with exponential backoff + fallback; job-level task retries; DQ gate fails the run if quarantine > threshold; failure e-mails.
- **Tests**: generator, config, FX calendar & cross-rate conversion, cleansing/DQ/dedup, and MERGE + SCD2 on real Delta tables (local Spark, ANSI on).

## What I'd do in production
| This project | AWS equivalent | Azure equivalent |
|---|---|---|
| UC Volume landing zone | S3 raw bucket (+ S3 event notifications) | ADLS Gen2 container |
| Auto Loader (directory listing) | Auto Loader **file-notification** mode on S3/SQS, or AWS Glue job bookmarks | Auto Loader + Event Grid, or ADF copy |
| Delta + Unity Catalog | Delta/Iceberg on S3 + Glue Data Catalog / Lake Formation | Delta on ADLS + Unity Catalog |
| Databricks Job | Databricks Workflows, or MWAA (Airflow) / Step Functions + Glue | ADF pipelines triggering Databricks |
| Gold serving | Redshift (COPY / Spectrum over S3) or Databricks SQL | Synapse / Fabric or Databricks SQL |
| Bundle deploy from UI | `databricks bundle deploy -t prod` in GitHub Actions with a **service principal** (OIDC) | same |

Also: service principal `run_as`, separate dev/prod catalogs, secrets in a secret scope, UC row filters/column masks
for PII, Lakehouse Monitoring + system tables for cost/freshness alerts, file-notification Auto Loader, and SLAs.

## Optional add-ons (after the minimal version runs)
1. Re-implement silver/gold as **Lakeflow Declarative Pipelines** with `@dp.expect_or_drop` expectations and `AUTO CDC` (formerly APPLY CHANGES) for SCD2.
2. Add the dashboard as a bundle resource (`.lvdash.json`) and a dashboard refresh task in the job.
3. CI step `databricks bundle validate` (needs `DATABRICKS_HOST`/token secrets).
4. Incremental gold MERGE; Lakehouse Monitoring on `fact_payments`; Genie space on gold tables.

## Verification status (honest)
- Checked against current Databricks docs: Free Edition is serverless-only with **restricted outbound internet**
  (hence the seed fallback); serverless supports `Trigger.AvailableNow` (not `ProcessingTime`), Spark Connect
  only (no RDD/cache), ANSI mode on; bundles can be deployed from a workspace Git folder.
- Frankfurter v2 response shape checked live; the seed file is a real API response.
- **Not yet executed end to end on a workspace, and unit tests not yet run** (authored without local Python).
  GitHub Actions runs them on first push — run the job and check CI before claiming results.
