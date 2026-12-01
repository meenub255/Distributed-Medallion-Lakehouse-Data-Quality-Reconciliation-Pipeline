"""Local Medallion Lakehouse Engine using real Delta Lake tables (deltalake) and DuckDB SQL Window Functions.

Mirrors the exact business logic of `src/lakehouse/` (PySpark/Databricks Serverless)
so the entire Bronze -> Silver -> Quarantine -> Gold -> Data Quality & SQL Reconciliation
pipeline can be executed, verified, and demoed on any laptop without needing Java or a cluster.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
import pyarrow as pa
import yaml
from deltalake import DeltaTable, write_deltalake

from data_generator.generate_datasets import generate_datasets


_LOCAL_STORAGE_OPTIONS = {"allow_unsafe_rename": "true"}


def _write_delta(df: pd.DataFrame, table_path: Path, mode: str = "overwrite") -> int:
    table_path.parent.mkdir(parents=True, exist_ok=True)
    arrow_tbl = pa.Table.from_pandas(df, preserve_index=False)
    write_deltalake(
        str(table_path),
        arrow_tbl,
        mode=mode,
        schema_mode="overwrite",
        storage_options=_LOCAL_STORAGE_OPTIONS,
    )
    return len(df)


def _read_delta(table_path: Path) -> pd.DataFrame:
    return DeltaTable(str(table_path), storage_options=_LOCAL_STORAGE_OPTIONS).to_pandas(engine="datafusion")


def run_local_pipeline(
    raw_dir: str | Path = "data/raw",
    warehouse_dir: str | Path = "lakehouse_tables",
    report_dir: str | Path = "reports",
    config_path: str | Path = "config/pipeline_config.yaml",
    regenerate_data: bool = True,
    allow_network: bool = True,
) -> dict[str, Any]:
    """Run the full Bronze -> Silver -> Gold -> Profiling/Anomaly/Reconciliation pipeline locally."""
    with open(config_path, "r", encoding="utf-8") as fh:
        config = yaml.safe_load(fh)

    raw_path = Path(raw_dir)
    wh_path = Path(warehouse_dir)
    rep_path = Path(report_dir)
    rep_path.mkdir(parents=True, exist_ok=True)

    batch_id = datetime.now(timezone.utc).strftime("batch_%Y%m%d_%H%M%S")
    ingested_at = datetime.now(timezone.utc).isoformat()

    gen_summary: dict[str, Any] = {}
    if regenerate_data or not (raw_path / "orders.csv").exists():
        gen_summary = generate_datasets(
            output_dir=raw_path,
            config_path=config_path,
            allow_network=allow_network,
        )

    con = duckdb.connect(database=":memory:")

    # =========================================================================
    # 1. BRONZE LAYER — Raw structured CSV + semi-structured JSON into Delta
    # =========================================================================
    bronze_dir = wh_path / "bronze"

    b_customers = pd.read_csv(raw_path / "customers.csv", dtype=str).fillna("")
    b_customers["_source_name"] = "customers_csv"
    b_customers["_batch_id"] = batch_id
    b_customers["_ingested_at"] = ingested_at
    _write_delta(b_customers, bronze_dir / "bronze_customers")

    b_products = pd.read_csv(raw_path / "products.csv", dtype=str).fillna("")
    b_products["_source_name"] = "products_csv"
    b_products["_batch_id"] = batch_id
    b_products["_ingested_at"] = ingested_at
    _write_delta(b_products, bronze_dir / "bronze_products")

    b_orders = pd.read_csv(raw_path / "orders.csv", dtype=str).fillna("")
    b_orders["_source_name"] = "orders_csv"
    b_orders["_batch_id"] = batch_id
    b_orders["_ingested_at"] = ingested_at
    _write_delta(b_orders, bronze_dir / "bronze_orders")

    fx_json = json.loads((raw_path / "fx_rates.json").read_text(encoding="utf-8"))
    b_fx = pd.DataFrame(
        [
            {
                "base_currency": fx_json["base"],
                "currency": curr,
                "rate_per_usd": float(rate),
                "as_of_date": fx_json["as_of_date"],
                "_source_name": fx_json["source"],
                "_batch_id": batch_id,
                "_ingested_at": ingested_at,
            }
            for curr, rate in fx_json["rates"].items()
        ]
    )
    _write_delta(b_fx, bronze_dir / "bronze_fx_rates")

    # Semi-structured JSONL stored as raw JSON payload strings + event keys in Bronze Delta
    raw_events = [
        json.loads(line)
        for line in (raw_path / "payment_events.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    b_payments = pd.DataFrame(
        [
            {
                "event_id": ev["event_id"],
                "order_id": ev["order_id"],
                "event_timestamp": ev["event_timestamp"],
                "raw_payload_json": json.dumps(ev),
                "_source_name": "payment_webhook_api",
                "_batch_id": batch_id,
                "_ingested_at": ingested_at,
            }
            for ev in raw_events
        ]
    )
    _write_delta(b_payments, bronze_dir / "bronze_payment_events")

    # Register Bronze Delta tables into DuckDB
    con.register("bronze_customers", _read_delta(bronze_dir / "bronze_customers"))
    con.register("bronze_products", _read_delta(bronze_dir / "bronze_products"))
    con.register("bronze_orders", _read_delta(bronze_dir / "bronze_orders"))
    con.register("bronze_fx_rates", _read_delta(bronze_dir / "bronze_fx_rates"))
    con.register("bronze_payment_events", _read_delta(bronze_dir / "bronze_payment_events"))

    # =========================================================================
    # 2. SILVER LAYER — Flatten JSON, Window Deduplication, Quarantine Routing
    # =========================================================================
    silver_dir = wh_path / "silver"

    # Customers: standardize + Window ROW_NUMBER deduplication
    s_customers = con.execute(
        """
        WITH cleaned AS (
            SELECT
                TRIM(customer_id) AS customer_id,
                TRIM(customer_name) AS customer_name,
                NULLIF(LOWER(TRIM(email)), '') AS email,
                UPPER(TRIM(country)) AS country,
                TRIM(segment) AS segment,
                CAST(signup_date AS DATE) AS signup_date,
                CAST(updated_at AS TIMESTAMPTZ) AS updated_at,
                ROW_NUMBER() OVER (
                    PARTITION BY TRIM(customer_id)
                    ORDER BY CAST(updated_at AS TIMESTAMPTZ) DESC NULLS LAST
                ) AS _rn
            FROM bronze_customers
            WHERE TRIM(COALESCE(customer_id, '')) <> ''
        )
        SELECT customer_id, customer_name, email, country, segment, signup_date, updated_at
        FROM cleaned
        WHERE _rn = 1
        """
    ).df()
    _write_delta(s_customers, silver_dir / "silver_customers")

    # Products
    s_products = con.execute(
        """
        SELECT
            TRIM(product_id) AS product_id,
            TRIM(product_name) AS product_name,
            TRIM(category) AS category,
            CAST(unit_price_usd AS DOUBLE) AS unit_price_usd,
            LOWER(TRIM(is_active)) = 'true' AS is_active
        FROM bronze_products
        WHERE TRIM(COALESCE(product_id, '')) <> ''
          AND TRY_CAST(unit_price_usd AS DOUBLE) > 0
        """
    ).df()
    _write_delta(s_products, silver_dir / "silver_products")

    # Flatten semi-structured nested JSON payment events + Window deduplication
    s_payments = con.execute(
        """
        WITH flattened AS (
            SELECT
                event_id,
                order_id,
                CAST(event_timestamp AS TIMESTAMPTZ) AS event_timestamp,
                json_extract_string(raw_payload_json, '$.payment.method') AS payment_method,
                json_extract_string(raw_payload_json, '$.payment.provider') AS payment_provider,
                CAST(json_extract(raw_payload_json, '$.payment.settled') AS BOOLEAN) AS is_settled,
                json_extract_string(raw_payload_json, '$.payment.card.brand') AS card_brand,
                json_extract_string(raw_payload_json, '$.payment.card.last4') AS card_last4,
                CAST(json_extract(raw_payload_json, '$.risk.score') AS DOUBLE) AS risk_score,
                CAST(json_array_length(json_extract(raw_payload_json, '$.risk.flags')) AS INTEGER) AS risk_flag_count,
                ROW_NUMBER() OVER (
                    PARTITION BY order_id
                    ORDER BY CAST(event_timestamp AS TIMESTAMPTZ) DESC NULLS LAST
                ) AS _rn
            FROM bronze_payment_events
            WHERE TRIM(COALESCE(order_id, '')) <> ''
        )
        SELECT
            event_id, order_id, event_timestamp, payment_method, payment_provider,
            is_settled, card_brand, card_last4, risk_score, risk_flag_count
        FROM flattened
        WHERE _rn = 1
        """
    ).df()
    _write_delta(s_payments, silver_dir / "silver_payment_events")
    con.register("silver_payment_events", _read_delta(silver_dir / "silver_payment_events"))

    allowed_currencies = ", ".join(f"'{c}'" for c in config["quality_rules"]["allowed_currencies"])
    allowed_statuses = ", ".join(f"'{s}'" for s in config["quality_rules"]["allowed_order_statuses"])

    # Orders validation + Quarantine split + Window deduplication + FX & Payment enrichment
    flagged_orders_sql = f"""
        WITH typed AS (
            SELECT
                NULLIF(TRIM(order_id), '') AS order_id,
                NULLIF(TRIM(customer_id), '') AS customer_id,
                NULLIF(TRIM(product_id), '') AS product_id,
                TRY_CAST(order_date AS DATE) AS order_date,
                TRY_CAST(quantity AS INTEGER) AS quantity,
                TRY_CAST(amount_local AS DOUBLE) AS amount_local,
                UPPER(TRIM(currency)) AS currency,
                UPPER(TRIM(order_status)) AS order_status,
                TRY_CAST(updated_at AS TIMESTAMPTZ) AS updated_at
            FROM bronze_orders
        )
        SELECT
            *,
            CASE
                WHEN order_id IS NULL THEN 'MISSING_ORDER_ID'
                WHEN customer_id IS NULL THEN 'MISSING_CUSTOMER_ID'
                WHEN amount_local IS NULL OR amount_local <= 0 THEN 'NON_POSITIVE_AMOUNT'
                WHEN quantity IS NULL OR quantity <= 0 THEN 'NON_POSITIVE_QUANTITY'
                WHEN currency NOT IN ({allowed_currencies}) THEN 'UNSUPPORTED_CURRENCY'
                WHEN order_status NOT IN ({allowed_statuses}) THEN 'INVALID_ORDER_STATUS'
                ELSE NULL
            END AS _failure_reason
        FROM typed
    """

    q_orders = con.execute(
        f"SELECT * FROM ({flagged_orders_sql}) WHERE _failure_reason IS NOT NULL"
    ).df()
    _write_delta(q_orders, silver_dir / "silver_orders_quarantine")

    s_orders = con.execute(
        f"""
        WITH valid_only AS (
            SELECT * EXCLUDE (_failure_reason)
            FROM ({flagged_orders_sql})
            WHERE _failure_reason IS NULL
        ),
        deduped AS (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY order_id
                    ORDER BY updated_at DESC NULLS LAST
                ) AS _rn
            FROM valid_only
        )
        SELECT
            d.order_id,
            d.customer_id,
            d.product_id,
            d.order_date,
            d.quantity,
            d.amount_local,
            d.currency,
            fx.rate_per_usd,
            ROUND(d.amount_local / fx.rate_per_usd, 2) AS amount_usd,
            d.order_status,
            d.updated_at,
            p.payment_method,
            p.payment_provider,
            p.card_brand,
            p.is_settled,
            p.risk_score
        FROM deduped d
        LEFT JOIN bronze_fx_rates fx ON d.currency = fx.currency
        LEFT JOIN silver_payment_events p ON d.order_id = p.order_id
        WHERE d._rn = 1
        """
    ).df()
    _write_delta(s_orders, silver_dir / "silver_orders")

    con.register("silver_customers", _read_delta(silver_dir / "silver_customers"))
    con.register("silver_products", _read_delta(silver_dir / "silver_products"))
    con.register("silver_orders", _read_delta(silver_dir / "silver_orders"))
    con.register("silver_orders_quarantine", _read_delta(silver_dir / "silver_orders_quarantine"))

    # =========================================================================
    # 3. GOLD LAYER — Curated Star Schema & BI KPI Marts
    # =========================================================================
    gold_dir = wh_path / "gold"

    g_dim_customers = con.execute(
        "SELECT customer_id, customer_name, email, country, segment, signup_date FROM silver_customers"
    ).df()
    _write_delta(g_dim_customers, gold_dir / "gold_dim_customers")

    g_dim_products = con.execute(
        "SELECT product_id, product_name, category, unit_price_usd, is_active FROM silver_products"
    ).df()
    _write_delta(g_dim_products, gold_dir / "gold_dim_products")

    g_fact_orders = con.execute(
        """
        SELECT
            o.order_id,
            o.order_date,
            o.customer_id,
            c.country,
            c.segment,
            o.product_id,
            p.category,
            o.quantity,
            o.currency,
            o.amount_local,
            o.amount_usd,
            o.order_status,
            o.payment_method,
            o.payment_provider,
            o.card_brand,
            o.is_settled,
            o.risk_score
        FROM silver_orders o
        INNER JOIN silver_customers c ON o.customer_id = c.customer_id
        INNER JOIN silver_products p ON o.product_id = p.product_id
        """
    ).df()
    _write_delta(g_fact_orders, gold_dir / "gold_fact_orders")

    con.register("gold_dim_customers", _read_delta(gold_dir / "gold_dim_customers"))
    con.register("gold_dim_products", _read_delta(gold_dir / "gold_dim_products"))
    con.register("gold_fact_orders", _read_delta(gold_dir / "gold_fact_orders"))

    g_daily_revenue = con.execute(
        """
        SELECT
            order_date,
            country,
            category,
            COUNT(DISTINCT order_id) AS order_count,
            SUM(quantity) AS total_units_sold,
            ROUND(SUM(amount_usd), 2) AS total_revenue_usd,
            ROUND(AVG(amount_usd), 2) AS avg_order_value_usd,
            ROUND(AVG(risk_score), 3) AS avg_risk_score
        FROM gold_fact_orders
        GROUP BY order_date, country, category
        ORDER BY order_date, country, category
        """
    ).df()
    _write_delta(g_daily_revenue, gold_dir / "gold_daily_revenue")

    g_customer_ltv = con.execute(
        """
        SELECT
            customer_id,
            country,
            segment,
            COUNT(DISTINCT order_id) AS lifetime_orders,
            ROUND(SUM(amount_usd), 2) AS lifetime_revenue_usd,
            MIN(order_date) AS first_order_date,
            MAX(order_date) AS last_order_date
        FROM gold_fact_orders
        WHERE order_status <> 'CANCELLED'
        GROUP BY customer_id, country, segment
        ORDER BY lifetime_revenue_usd DESC
        """
    ).df()
    _write_delta(g_customer_ltv, gold_dir / "gold_customer_ltv")

    con.register("gold_daily_revenue", _read_delta(gold_dir / "gold_daily_revenue"))

    # =========================================================================
    # 4. AUTOMATED DATA PROFILING, ANOMALY DETECTION & SQL RECONCILIATION
    # =========================================================================
    audit_dir = wh_path / "audit"
    checked_at = datetime.now(timezone.utc).isoformat()

    # 4a. Automated Column Data Profiling (null rates & cardinality)
    profile_tables = {
        "silver_customers": s_customers,
        "silver_orders": s_orders,
        "silver_payment_events": s_payments,
        "gold_fact_orders": g_fact_orders,
    }
    max_null_warn = float(config["quality_rules"]["max_null_pct_warning"])
    profile_rows = []
    for tbl_name, df_tbl in profile_tables.items():
        n_rows = len(df_tbl)
        for col in df_tbl.columns:
            null_cnt = int(df_tbl[col].isna().sum())
            null_pct = round(null_cnt / n_rows, 4) if n_rows else 0.0
            distinct_cnt = int(df_tbl[col].nunique(dropna=True))
            profile_rows.append(
                {
                    "profiled_at": checked_at,
                    "table_name": tbl_name,
                    "column_name": col,
                    "total_rows": n_rows,
                    "null_count": null_cnt,
                    "null_pct": null_pct,
                    "distinct_count": distinct_cnt,
                    "status": "WARN_HIGH_NULLS" if null_pct > max_null_warn else "OK",
                }
            )
    audit_profile = pd.DataFrame(profile_rows)
    _write_delta(audit_profile, audit_dir / "audit_data_profile")

    # 4b. Rolling 7-Day Window Function Anomaly Detection (Z-Score)
    z_thresh = float(config["quality_rules"]["anomaly_zscore_threshold"])
    audit_anomalies = con.execute(
        f"""
        WITH daily AS (
            SELECT
                order_date,
                SUM(order_count) AS daily_orders,
                ROUND(SUM(total_revenue_usd), 2) AS daily_revenue_usd
            FROM gold_daily_revenue
            GROUP BY order_date
        ),
        windowed AS (
            SELECT
                order_date,
                daily_orders,
                daily_revenue_usd,
                ROUND(AVG(daily_revenue_usd) OVER (
                    ORDER BY order_date ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING
                ), 2) AS rolling_7d_avg_usd,
                ROUND(STDDEV_SAMP(daily_revenue_usd) OVER (
                    ORDER BY order_date ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING
                ), 2) AS rolling_7d_std_usd
            FROM daily
        )
        SELECT
            order_date,
            daily_orders,
            daily_revenue_usd,
            rolling_7d_avg_usd,
            rolling_7d_std_usd,
            CASE
                WHEN rolling_7d_std_usd IS NOT NULL AND rolling_7d_std_usd > 0
                THEN ROUND((daily_revenue_usd - rolling_7d_avg_usd) / rolling_7d_std_usd, 2)
                ELSE 0.0
            END AS z_score,
            CASE
                WHEN rolling_7d_std_usd IS NOT NULL
                 AND rolling_7d_std_usd > 0
                 AND ABS((daily_revenue_usd - rolling_7d_avg_usd) / rolling_7d_std_usd) >= {z_thresh}
                THEN TRUE
                ELSE FALSE
            END AS is_anomaly
        FROM windowed
        ORDER BY order_date
        """
    ).df()
    audit_anomalies["checked_at"] = checked_at
    _write_delta(audit_anomalies, audit_dir / "audit_revenue_anomalies")

    # 4c. End-to-End SQL Reconciliation Checks
    tol = float(config["quality_rules"]["revenue_reconciliation_tolerance_usd"])
    audit_recon = con.execute(
        f"""
        WITH bronze_distinct AS (
            SELECT COUNT(DISTINCT TRIM(order_id)) AS cnt
            FROM bronze_orders
            WHERE TRIM(COALESCE(order_id, '')) <> ''
        ),
        silver_stats AS (
            SELECT COUNT(*) AS cnt, ROUND(SUM(amount_usd), 2) AS total_usd
            FROM silver_orders
        ),
        quarantine_distinct AS (
            SELECT COUNT(DISTINCT order_id) AS cnt
            FROM silver_orders_quarantine
            WHERE order_id IS NOT NULL
        ),
        gold_fact_stats AS (
            SELECT COUNT(*) AS cnt, ROUND(SUM(amount_usd), 2) AS total_usd
            FROM gold_fact_orders
        ),
        gold_rev_stats AS (
            SELECT ROUND(SUM(total_revenue_usd), 2) AS total_usd
            FROM gold_daily_revenue
        ),
        orphan_customers AS (
            SELECT COUNT(*) AS cnt
            FROM gold_fact_orders f
            LEFT JOIN gold_dim_customers c ON f.customer_id = c.customer_id
            WHERE c.customer_id IS NULL
        )
        SELECT
            'row_balance_bronze_vs_silver_plus_quarantine' AS check_name,
            CAST(b.cnt AS DOUBLE) AS expected_value,
            CAST(s.cnt + q.cnt AS DOUBLE) AS actual_value,
            ABS(CAST(b.cnt AS DOUBLE) - CAST(s.cnt + q.cnt AS DOUBLE)) AS variance,
            CASE WHEN b.cnt = (s.cnt + q.cnt) THEN 'PASS' ELSE 'FAIL' END AS status
        FROM bronze_distinct b CROSS JOIN silver_stats s CROSS JOIN quarantine_distinct q

        UNION ALL

        SELECT
            'revenue_reconciliation_silver_vs_gold_fact' AS check_name,
            s.total_usd AS expected_value,
            gf.total_usd AS actual_value,
            ROUND(ABS(s.total_usd - gf.total_usd), 4) AS variance,
            CASE WHEN ABS(s.total_usd - gf.total_usd) <= {tol} THEN 'PASS' ELSE 'FAIL' END AS status
        FROM silver_stats s CROSS JOIN gold_fact_stats gf

        UNION ALL

        SELECT
            'revenue_reconciliation_gold_fact_vs_daily_mart' AS check_name,
            gf.total_usd AS expected_value,
            gr.total_usd AS actual_value,
            ROUND(ABS(gf.total_usd - gr.total_usd), 4) AS variance,
            CASE WHEN ABS(gf.total_usd - gr.total_usd) <= {tol} THEN 'PASS' ELSE 'FAIL' END AS status
        FROM gold_fact_stats gf CROSS JOIN gold_rev_stats gr

        UNION ALL

        SELECT
            'referential_integrity_orphan_customers' AS check_name,
            0.0 AS expected_value,
            CAST(o.cnt AS DOUBLE) AS actual_value,
            CAST(o.cnt AS DOUBLE) AS variance,
            CASE WHEN o.cnt = 0 THEN 'PASS' ELSE 'FAIL' END AS status
        FROM orphan_customers o
        """
    ).df()
    audit_recon["checked_at"] = checked_at
    _write_delta(audit_recon, audit_dir / "audit_reconciliation_results")

    # =========================================================================
    # 5. WRITE HUMAN-READABLE MARKDOWN DQ & RECONCILIATION REPORT
    # =========================================================================
    anomalies_only = audit_anomalies[audit_anomalies["is_anomaly"] == True]  # noqa: E712
    null_warnings = audit_profile[audit_profile["null_count"] > 0]
    quarantine_breakdown = (
        q_orders.groupby("_failure_reason").size().reset_index(name="row_count")
        if len(q_orders) > 0
        else pd.DataFrame(columns=["_failure_reason", "row_count"])
    )

    report_md = _build_markdown_report(
        batch_id=batch_id,
        counts={
            "bronze_orders": len(b_orders),
            "silver_orders_valid": len(s_orders),
            "silver_orders_quarantine": len(q_orders),
            "gold_fact_orders": len(g_fact_orders),
            "gold_daily_revenue_rows": len(g_daily_revenue),
            "gold_customer_ltv_rows": len(g_customer_ltv),
        },
        recon_df=audit_recon,
        anomalies_df=anomalies_only,
        quarantine_df=quarantine_breakdown,
        null_df=null_warnings,
    )
    report_file = rep_path / "dq_reconciliation_report.md"
    report_file.write_text(report_md, encoding="utf-8")

    con.close()

    failed_checks = audit_recon[audit_recon["status"] != "PASS"]
    return {
        "batch_id": batch_id,
        "generated_data": gen_summary,
        "layer_counts": {
            "bronze_customers": len(b_customers),
            "bronze_products": len(b_products),
            "bronze_orders": len(b_orders),
            "bronze_payment_events": len(b_payments),
            "bronze_fx_rates": len(b_fx),
            "silver_customers": len(s_customers),
            "silver_products": len(s_products),
            "silver_payment_events": len(s_payments),
            "silver_orders": len(s_orders),
            "silver_orders_quarantine": len(q_orders),
            "gold_dim_customers": len(g_dim_customers),
            "gold_dim_products": len(g_dim_products),
            "gold_fact_orders": len(g_fact_orders),
            "gold_daily_revenue": len(g_daily_revenue),
            "gold_customer_ltv": len(g_customer_ltv),
        },
        "reconciliation_passed": len(failed_checks) == 0,
        "reconciliation_results": audit_recon.drop(columns=["checked_at"]).to_dict(orient="records"),
        "anomalies_flagged": len(anomalies_only),
        "anomaly_dates": [str(d)[:10] for d in anomalies_only["order_date"].tolist()],
        "report_path": str(report_file.resolve()),
    }


def _df_to_md_table(df: pd.DataFrame) -> str:
    if df.empty:
        return "_None_\n"
    cols = list(df.columns)
    lines = [
        "| " + " | ".join(cols) + " |",
        "| " + " | ".join("---" for _ in cols) + " |",
    ]
    for _, row in df.iterrows():
        vals = [str(row[c]) for c in cols]
        lines.append("| " + " | ".join(vals) + " |")
    return "\n".join(lines) + "\n"


def _build_markdown_report(
    batch_id: str,
    counts: dict[str, int],
    recon_df: pd.DataFrame,
    anomalies_df: pd.DataFrame,
    quarantine_df: pd.DataFrame,
    null_df: pd.DataFrame,
) -> str:
    summary_df = pd.DataFrame(
        [{"Metric": k, "Value": v} for k, v in counts.items()]
    )
    recon_view = recon_df[["check_name", "expected_value", "actual_value", "variance", "status"]]
    anom_view = anomalies_df[
        ["order_date", "daily_orders", "daily_revenue_usd", "rolling_7d_avg_usd", "z_score"]
    ]
    null_view = null_df[["table_name", "column_name", "null_count", "null_pct", "status"]]

    return f"""# Medallion Lakehouse — Data Quality & Reconciliation Report

- **Batch ID:** `{batch_id}`
- **Engine:** Delta Lake (`deltalake`) + DuckDB SQL Window Functions (Local) / PySpark (Databricks)

## 1. Layer Row Counts
{_df_to_md_table(summary_df)}
## 2. End-to-End SQL Reconciliation Checks
{_df_to_md_table(recon_view)}
## 3. Rolling 7-Day Window Revenue Anomalies (|z-score| >= 2.5)
{_df_to_md_table(anom_view)}
## 4. Silver Quarantine Breakdown
{_df_to_md_table(quarantine_df)}
## 5. Columns with Detected Nulls (Automated Data Profiling)
{_df_to_md_table(null_view)}
"""

