"""End-to-end unit and integration tests for the Medallion Lakehouse & DQ Reconciliation Pipeline."""

from __future__ import annotations

import ast
from pathlib import Path

from deltalake import DeltaTable

from local_runner.pipeline import run_local_pipeline


def test_end_to_end_medallion_pipeline_and_dq_checks(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    wh_dir = tmp_path / "warehouse"
    report_dir = tmp_path / "reports"

    result = run_local_pipeline(
        raw_dir=raw_dir,
        warehouse_dir=wh_dir,
        report_dir=report_dir,
        regenerate_data=True,
        allow_network=False,
    )

    # 1. Verify Delta Lake transaction logs exist across Bronze, Silver, Gold, Audit
    expected_delta_tables = [
        wh_dir / "bronze" / "bronze_orders",
        wh_dir / "bronze" / "bronze_payment_events",
        wh_dir / "silver" / "silver_orders",
        wh_dir / "silver" / "silver_orders_quarantine",
        wh_dir / "silver" / "silver_customers",
        wh_dir / "gold" / "gold_fact_orders",
        wh_dir / "gold" / "gold_daily_revenue",
        wh_dir / "audit" / "audit_data_profile",
        wh_dir / "audit" / "audit_revenue_anomalies",
        wh_dir / "audit" / "audit_reconciliation_results",
    ]
    for tbl in expected_delta_tables:
        assert (tbl / "_delta_log").is_dir(), f"Missing _delta_log for {tbl}"

    # 2. Verify deduplication on Silver customers & orders (zero duplicate keys)
    s_customers = DeltaTable(str(wh_dir / "silver" / "silver_customers")).to_pandas(engine="datafusion")
    assert len(s_customers) == 150
    assert s_customers["customer_id"].is_unique

    s_orders = DeltaTable(str(wh_dir / "silver" / "silver_orders")).to_pandas(engine="datafusion")
    assert s_orders["order_id"].is_unique
    assert s_orders["payment_method"].notna().all()
    assert s_orders["amount_usd"].gt(0).all()

    # 3. Verify all 6 injected dirty order types were quarantined with explicit reasons
    quarantine = DeltaTable(str(wh_dir / "silver" / "silver_orders_quarantine")).to_pandas(engine="datafusion")
    assert len(quarantine) == 6
    expected_reasons = {
        "MISSING_ORDER_ID",
        "MISSING_CUSTOMER_ID",
        "NON_POSITIVE_AMOUNT",
        "NON_POSITIVE_QUANTITY",
        "UNSUPPORTED_CURRENCY",
        "INVALID_ORDER_STATUS",
    }
    assert set(quarantine["_failure_reason"]) == expected_reasons

    # 4. Verify rolling 7-day window anomaly detector flags injected Day 28 (2026-11-28) revenue spike
    assert result["anomalies_flagged"] >= 1
    assert "2026-11-28" in result["anomaly_dates"]

    # 5. Verify all 4 end-to-end SQL reconciliation checks PASSED
    assert result["reconciliation_passed"] is True
    assert len(result["reconciliation_results"]) == 4
    assert all(r["status"] == "PASS" for r in result["reconciliation_results"])

    # 6. Verify Markdown DQ report was generated
    report_path = Path(result["report_path"])
    assert report_path.exists()
    content = report_path.read_text(encoding="utf-8")
    assert "row_balance_bronze_vs_silver_plus_quarantine" in content
    assert "2026-11-28" in content


def test_databricks_pyspark_modules_and_notebooks_parse_cleanly() -> None:
    """Verify all Databricks serverless PySpark modules and notebooks have valid Python syntax."""
    root = Path(__file__).resolve().parent.parent
    py_files = list((root / "src" / "lakehouse").glob("*.py")) + list((root / "notebooks").glob("*.py"))
    assert len(py_files) >= 8

    for py_file in py_files:
        source = py_file.read_text(encoding="utf-8")
        ast.parse(source, filename=str(py_file))

