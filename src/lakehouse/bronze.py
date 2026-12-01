"""Bronze Layer: Raw ingestion of structured CSV files and semi-structured JSON/API data into Delta tables."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

import requests
from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F


def fq_table(catalog: str, schema: str, table: str) -> str:
    return f"`{catalog}`.`{schema}`.`{table}`"


def ensure_schema(spark: SparkSession, catalog: str, schema: str) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")


def add_ingestion_metadata(df: DataFrame, source_name: str, batch_id: str) -> DataFrame:
    return (
        df.withColumn("_source_name", F.lit(source_name))
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def ingest_structured_csv(
    spark: SparkSession,
    source_path: str,
    target_table: str,
    source_name: str,
    batch_id: str,
) -> int:
    """Ingest a structured CSV file from a UC Volume or local path into a Bronze Delta table."""
    df = (
        spark.read.option("header", "true")
        .option("inferSchema", "false")  # Keep raw strings in Bronze to prevent schema-inference failures
        .csv(source_path)
    )
    enriched = add_ingestion_metadata(df, source_name, batch_id)
    (
        enriched.write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .saveAsTable(target_table)
    )
    return enriched.count()


def ingest_payment_events_json(
    spark: SparkSession,
    source_path: str,
    target_table: str,
    batch_id: str,
) -> int:
    """Ingest semi-structured nested JSONL payment events into a Bronze Delta table."""
    df = spark.read.json(source_path)
    enriched = add_ingestion_metadata(df, "payment_webhook_api", batch_id)
    (
        enriched.write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .saveAsTable(target_table)
    )
    return enriched.count()


def ingest_fx_rates_api(
    spark: SparkSession,
    target_table: str,
    batch_id: str,
    api_url: str = "https://api.frankfurter.app/latest?from=USD",
    fallback_rates: dict[str, float] | None = None,
) -> int:
    """Fetch live semi-structured FX rates JSON via REST API (with fallback) and write to Bronze Delta."""
    defaults = fallback_rates or {
        "USD": 1.0,
        "EUR": 0.92,
        "GBP": 0.79,
        "INR": 84.10,
        "CAD": 1.38,
        "AUD": 1.53,
    }
    as_of = datetime.now(timezone.utc).date().isoformat()
    rates = dict(defaults)
    source_label = "fallback_fx_snapshot"

    try:
        resp = requests.get(api_url, timeout=5)
        resp.raise_for_status()
        payload = resp.json()
        as_of = payload.get("date", as_of)
        api_rates = {"USD": 1.0, **payload.get("rates", {})}
        rates = {k: float(api_rates.get(k, v)) for k, v in defaults.items()}
        source_label = api_url
    except Exception:
        pass

    rows: list[dict[str, Any]] = [
        {"base_currency": "USD", "currency": curr, "rate_per_usd": float(rate), "as_of_date": as_of}
        for curr, rate in rates.items()
    ]
    df = spark.createDataFrame(rows)
    enriched = add_ingestion_metadata(df, source_label, batch_id)
    (
        enriched.write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .saveAsTable(target_table)
    )
    return len(rows)


def run_bronze_layer(
    spark: SparkSession,
    catalog: str,
    schema: str,
    raw_volume_path: str,
    batch_id: str | None = None,
) -> dict[str, int]:
    """Execute full Bronze ingestion for structured CSVs and semi-structured JSON/API sources."""
    ensure_schema(spark, catalog, schema)
    bid = batch_id or datetime.now(timezone.utc).strftime("batch_%Y%m%d_%H%M%S")
    base = raw_volume_path.rstrip("/")

    counts = {
        "bronze_customers": ingest_structured_csv(
            spark, f"{base}/customers.csv", fq_table(catalog, schema, "bronze_customers"), "customers_csv", bid
        ),
        "bronze_products": ingest_structured_csv(
            spark, f"{base}/products.csv", fq_table(catalog, schema, "bronze_products"), "products_csv", bid
        ),
        "bronze_orders": ingest_structured_csv(
            spark, f"{base}/orders.csv", fq_table(catalog, schema, "bronze_orders"), "orders_csv", bid
        ),
        "bronze_payment_events": ingest_payment_events_json(
            spark, f"{base}/payment_events.jsonl", fq_table(catalog, schema, "bronze_payment_events"), bid
        ),
        "bronze_fx_rates": ingest_fx_rates_api(
            spark, fq_table(catalog, schema, "bronze_fx_rates"), bid
        ),
    }
    print(f"[BRONZE] Completed batch={bid}: {json.dumps(counts)}")
    return counts

