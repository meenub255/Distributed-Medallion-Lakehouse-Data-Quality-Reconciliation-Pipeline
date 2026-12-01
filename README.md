# Distributed Medallion Lakehouse & Data Quality Reconciliation Pipeline

An end-to-end **Bronze–Silver–Gold Medallion Lakehouse** built for **Databricks Serverless (PySpark + Delta Lake + Unity Catalog)** with a **Zero-Java Local Delta Lake Runner (`deltalake` + `DuckDB`)** so you can run, test, and inspect real Delta tables and SQL reconciliation reports locally in seconds.

## Architecture

```text
Structured CSVs (Orders, Customers, Products)
  + Semi-Structured Nested JSON / REST API (Payment Webhooks, Live FX Rates)
                    │
                    ▼
┌───────────────────────────────────────────────────────────────────┐
│ BRONZE LAYER (Raw Append-Only Delta Tables + Audit Metadata)      │
│   bronze_customers, bronze_products, bronze_orders,               │
│   bronze_payment_events, bronze_fx_rates                          │
└───────────────────────────────────┬───────────────────────────────┘
                                    │
          ┌─────────────────────────┴──────────────────────────┐
          ▼                                                    ▼
┌────────────────────────────────────┐   ┌───────────────────────────────┐
│ SILVER LAYER (Clean Delta Tables)  │   │ QUARANTINE (Dead-Letter)      │
│ • Flatten nested JSON structs      │   │ • silver_orders_quarantine    │
│ • Window ROW_NUMBER deduplication  │   │ • Explicit _failure_reason    │
│ • Multi-currency USD normalization │   │   (null keys, negative amt,   │
│ • Idempotent Delta MERGE upserts   │   │    bad currency/status)       │
└─────────────────┬──────────────────┘   └───────────────────────────────┘
                  │
                  ▼
┌───────────────────────────────────────────────────────────────────┐
│ GOLD LAYER (Curated BI Star Schema & Pre-Aggregated KPI Marts)    │
│   gold_dim_customers, gold_dim_products, gold_fact_orders,        │
│   gold_daily_revenue, gold_customer_ltv                           │
└───────────────────────────────────┬───────────────────────────────┘
                                    │
                                    ▼
┌───────────────────────────────────────────────────────────────────┐
│ AUTOMATED DATA QUALITY & SQL RECONCILIATION AUDIT LAYER           │
│ • Column profiling (null counts, null %, distinct cardinality)    │
│ • Rolling 7-day Window z-score revenue anomaly detection          │
│ • SQL reconciliation (Bronze vs Silver+Quarantine row balance,    │
│   Silver vs Gold revenue totals, zero orphan foreign keys)        │
│ • Tables: audit_data_profile, audit_revenue_anomalies,            │
│           audit_reconciliation_results                            │
└───────────────────────────────────────────────────────────────────┘
```

## Project Structure

```text
├── config/
│   └── pipeline_config.yaml           # Thresholds, currencies, FX API & fallback config
├── databricks.yml                     # Databricks Declarative Automation Bundle (DAB)
├── resources/
│   └── medallion_pipeline.job.yml     # Serverless Lakeflow multi-task DAG job
├── notebooks/
│   ├── 01_bronze_ingest.py            # Databricks task 1: Bronze ingestion
│   ├── 02_silver_transform.py         # Databricks task 2: Silver transform & quarantine
│   ├── 03_gold_publish.py             # Databricks task 3: Curated BI Star Schema & marts
│   └── 04_dq_reconciliation.py        # Databricks task 4: Profiling, anomalies & SQL recon
├── src/
│   ├── data_generator/
│   │   └── generate_datasets.py       # Generates CSV + nested JSON + live/fallback FX API
│   ├── lakehouse/                     # Serverless PySpark + Delta Lake modules (Databricks)
│   │   ├── bronze.py
│   │   ├── silver.py
│   │   ├── gold.py
│   │   └── quality.py
│   └── local_runner/
│       └── pipeline.py                # Zero-Java local Delta Lake + DuckDB SQL engine
├── tests/
│   └── test_pipeline.py               # Automated pytest integration & syntax tests
├── run_pipeline.py                    # One-command local runner
└── pyproject.toml
```

## Quick Start (Local — Zero Java Required)

```bash
# 1. Install dependencies
uv sync --extra dev

# 2. Run the full Bronze -> Silver -> Gold -> DQ Reconciliation pipeline
uv run python run_pipeline.py

# 3. Run the automated test suite
uv run pytest -v
```

### What gets created locally
- **Raw datasets:** `data/raw/` (`customers.csv`, `products.csv`, `orders.csv`, `payment_events.jsonl`, `fx_rates.json`)
- **Real Delta Lake tables (with `_delta_log/`):**
  - `lakehouse_tables/bronze/*`
  - `lakehouse_tables/silver/*` (including `silver_orders_quarantine`)
  - `lakehouse_tables/gold/*` (Star Schema + BI marts)
  - `lakehouse_tables/audit/*` (Profiling, Anomalies, Reconciliation)
- **Data Quality & Reconciliation Report:** `reports/dq_reconciliation_report.md`

## Deploy to Databricks (Serverless Lakeflow Job via DABs)

1. Install and authenticate the Databricks CLI:
   ```bash
   databricks auth login --host https://<your-workspace-url> --profile dev
   ```
2. Upload generated raw files from `data/raw/` into your Unity Catalog Volume (`/Volumes/main/ecommerce_lakehouse_dev/raw_landing/`).
3. Validate, deploy, and run the serverless Lakeflow Job:
   ```bash
   databricks bundle validate -t dev --profile dev
   databricks bundle deploy -t dev --profile dev
   databricks bundle run medallion_lakehouse_job -t dev --profile dev
   ```

## Key Engineering Highlights
- **Serverless-Ready PySpark:** Pure DataFrame/Spark SQL APIs, Unity Catalog three-part naming, `/Volumes/...` storage, and serverless `STANDARD` job compute.
- **Window-Function Deduplication:** `ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC)` resolves late-arriving updates deterministically.
- **Quarantine Pattern:** Corrupt records (null keys, negative amounts, invalid currencies/statuses) are isolated in `silver_orders_quarantine` with explicit `_failure_reason` tags instead of silently dropped.
- **Statistical Anomaly Detection:** Rolling 7-day `AVG`/`STDDEV_SAMP` window functions compute daily revenue z-scores and flag spikes (`|z| >= 2.5`).
- **Automated SQL Reconciliation:** Enforces cross-layer row-count balance (`bronze_distinct == silver_valid + quarantine_distinct`), USD revenue parity across Silver/Gold Fact/Gold Mart within `$0.05`, and zero orphan foreign keys.

