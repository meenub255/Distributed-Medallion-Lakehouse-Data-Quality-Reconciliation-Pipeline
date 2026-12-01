"""Automated Data Profiling, Window-Function Anomaly Detection, and SQL Reconciliation Engine."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pyspark.sql import SparkSession, Window
import pyspark.sql.functions as F

from lakehouse.bronze import fq_table


def run_data_profiling(spark: SparkSession, catalog: str, schema: str, tables: list[str]) -> int:
    """Compute column-level null counts, null rates, and distinct cardinalities across Lakehouse tables."""
    run_ts = datetime.now(timezone.utc).isoformat()
    profile_rows = []

    for tbl_short in tables:
        full_name = fq_table(catalog, schema, tbl_short)
        df = spark.table(full_name)
        total_rows = df.count()
        if total_rows == 0:
            continue

        agg_exprs = []
        for col_name in df.columns:
            agg_exprs.append(F.sum(F.when(F.col(col_name).isNull(), 1).otherwise(0)).alias(f"{col_name}__nulls"))
            agg_exprs.append(F.countDistinct(F.col(col_name)).alias(f"{col_name}__distinct"))

        stats = df.agg(*agg_exprs).collect()[0].asDict()
        for col_name in df.columns:
            null_cnt = int(stats[f"{col_name}__nulls"] or 0)
            distinct_cnt = int(stats[f"{col_name}__distinct"] or 0)
            null_pct = round(null_cnt / total_rows, 4)
            profile_rows.append(
                {
                    "profiled_at": run_ts,
                    "table_name": tbl_short,
                    "column_name": col_name,
                    "total_rows": total_rows,
                    "null_count": null_cnt,
                    "null_pct": null_pct,
                    "distinct_count": distinct_cnt,
                    "status": "WARN_HIGH_NULLS" if null_pct > 0.05 else "OK",
                }
            )

    profile_df = spark.createDataFrame(profile_rows)
    profile_df.write.format("delta").mode("overwrite").saveAsTable(
        fq_table(catalog, schema, "audit_data_profile")
    )
    return len(profile_rows)


def run_anomaly_detection(
    spark: SparkSession,
    catalog: str,
    schema: str,
    zscore_threshold: float = 2.5,
) -> int:
    """Detect daily revenue anomalies using a 7-day rolling PySpark Window z-score."""
    daily = (
        spark.table(fq_table(catalog, schema, "gold_daily_revenue"))
        .groupBy("order_date")
        .agg(
            F.sum("order_count").alias("daily_orders"),
            F.round(F.sum("total_revenue_usd"), 2).alias("daily_revenue_usd"),
        )
    )

    w7 = Window.orderBy("order_date").rowsBetween(-7, -1)

    scored = (
        daily.withColumn("rolling_7d_avg_usd", F.round(F.avg("daily_revenue_usd").over(w7), 2))
        .withColumn("rolling_7d_std_usd", F.round(F.stddev_samp("daily_revenue_usd").over(w7), 2))
        .withColumn(
            "z_score",
            F.when(
                F.col("rolling_7d_std_usd").isNotNull() & (F.col("rolling_7d_std_usd") > 0),
                F.round((F.col("daily_revenue_usd") - F.col("rolling_7d_avg_usd")) / F.col("rolling_7d_std_usd"), 2),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn("is_anomaly", F.abs(F.col("z_score")) >= F.lit(zscore_threshold))
        .withColumn("checked_at", F.current_timestamp())
    )

    scored.write.format("delta").mode("overwrite").saveAsTable(
        fq_table(catalog, schema, "audit_revenue_anomalies")
    )
    return scored.filter(F.col("is_anomaly")).count()


def run_sql_reconciliation(
    spark: SparkSession,
    catalog: str,
    schema: str,
    tolerance_usd: float = 0.05,
    fail_on_error: bool = True,
) -> list[dict]:
    """Execute end-to-end SQL reconciliation checks across Bronze, Silver, Quarantine, and Gold layers."""
    b_ord = fq_table(catalog, schema, "bronze_orders")
    s_ord = fq_table(catalog, schema, "silver_orders")
    q_ord = fq_table(catalog, schema, "silver_orders_quarantine")
    g_fact = fq_table(catalog, schema, "gold_fact_orders")
    g_rev = fq_table(catalog, schema, "gold_daily_revenue")
    g_cust = fq_table(catalog, schema, "gold_dim_customers")

    recon_sql = f"""
    WITH bronze_distinct AS (
      SELECT COUNT(DISTINCT order_id) AS cnt
      FROM {b_ord}
      WHERE TRIM(COALESCE(order_id, '')) <> ''
    ),
    silver_cnt AS (
      SELECT COUNT(*) AS cnt, ROUND(SUM(amount_usd), 2) AS total_usd FROM {s_ord}
    ),
    quarantine_distinct AS (
      SELECT COUNT(DISTINCT order_id) AS cnt
      FROM {q_ord}
      WHERE TRIM(COALESCE(order_id, '')) <> ''
    ),
    gold_fact_stats AS (
      SELECT COUNT(*) AS cnt, ROUND(SUM(amount_usd), 2) AS total_usd FROM {g_fact}
    ),
    gold_rev_stats AS (
      SELECT ROUND(SUM(total_revenue_usd), 2) AS total_usd FROM {g_rev}
    ),
    orphan_customers AS (
      SELECT COUNT(*) AS cnt
      FROM {g_fact} f
      LEFT ANTI JOIN {g_cust} c ON f.customer_id = c.customer_id
    )
    SELECT
      'row_balance_bronze_vs_silver_plus_quarantine' AS check_name,
      CAST(b.cnt AS DOUBLE) AS expected_value,
      CAST(s.cnt + q.cnt AS DOUBLE) AS actual_value,
      ABS(CAST(b.cnt AS DOUBLE) - CAST(s.cnt + q.cnt AS DOUBLE)) AS variance,
      CASE WHEN b.cnt = (s.cnt + q.cnt) THEN 'PASS' ELSE 'FAIL' END AS status
    FROM bronze_distinct b CROSS JOIN silver_cnt s CROSS JOIN quarantine_distinct q

    UNION ALL

    SELECT
      'revenue_reconciliation_silver_vs_gold_fact' AS check_name,
      s.total_usd AS expected_value,
      gf.total_usd AS actual_value,
      ROUND(ABS(s.total_usd - gf.total_usd), 4) AS variance,
      CASE WHEN ABS(s.total_usd - gf.total_usd) <= {tolerance_usd} THEN 'PASS' ELSE 'FAIL' END AS status
    FROM silver_cnt s CROSS JOIN gold_fact_stats gf

    UNION ALL

    SELECT
      'revenue_reconciliation_gold_fact_vs_daily_mart' AS check_name,
      gf.total_usd AS expected_value,
      gr.total_usd AS actual_value,
      ROUND(ABS(gf.total_usd - gr.total_usd), 4) AS variance,
      CASE WHEN ABS(gf.total_usd - gr.total_usd) <= {tolerance_usd} THEN 'PASS' ELSE 'FAIL' END AS status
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

    recon_df = spark.sql(recon_sql).withColumn("checked_at", F.current_timestamp())
    recon_df.write.format("delta").mode("overwrite").saveAsTable(
        fq_table(catalog, schema, "audit_reconciliation_results")
    )

    results = [row.asDict() for row in recon_df.collect()]
    failed = [r for r in results if r["status"] != "PASS"]
    print(f"[DQ RECONCILIATION] Checks={len(results)} Failed={len(failed)}")
    if fail_on_error and failed:
        raise RuntimeError(f"SQL reconciliation failed: {json.dumps(failed, default=str)}")
    return results


def run_quality_suite(spark: SparkSession, catalog: str, schema: str) -> dict:
    """Run automated data profiling, rolling anomaly detection, and SQL reconciliation."""
    profiled_cols = run_data_profiling(
        spark,
        catalog,
        schema,
        ["silver_customers", "silver_orders", "silver_payment_events", "gold_fact_orders"],
    )
    anomalies_found = run_anomaly_detection(spark, catalog, schema)
    recon_results = run_sql_reconciliation(spark, catalog, schema)

    summary = {
        "profiled_columns": profiled_cols,
        "anomalies_flagged": anomalies_found,
        "reconciliation_checks": len(recon_results),
        "reconciliation_passed": sum(1 for r in recon_results if r["status"] == "PASS"),
    }
    print(f"[QUALITY SUITE] Completed: {json.dumps(summary)}")
    return summary

