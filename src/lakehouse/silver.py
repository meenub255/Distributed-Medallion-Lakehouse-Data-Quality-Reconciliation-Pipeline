"""Silver Layer: Cleansing, nested JSON flattening, window deduplication, quarantine routing, and Delta MERGE."""

from __future__ import annotations

import json
from pyspark.sql import DataFrame, SparkSession, Window
import pyspark.sql.functions as F

from lakehouse.bronze import fq_table

ALLOWED_CURRENCIES = ["USD", "EUR", "GBP", "INR", "CAD", "AUD"]
ALLOWED_STATUSES = ["COMPLETED", "SHIPPED", "PROCESSING", "CANCELLED"]


def deduplicate_latest(df: DataFrame, key_col: str, order_col: str) -> DataFrame:
    """Deduplicate records using a PySpark Window function keeping the latest event per key."""
    w = Window.partitionBy(key_col).orderBy(F.col(order_col).desc_nulls_last())
    return (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def transform_customers(spark: SparkSession, catalog: str, schema: str) -> int:
    raw = spark.table(fq_table(catalog, schema, "bronze_customers"))
    cleaned = (
        raw.withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn("email", F.when(F.trim(F.col("email")) == "", F.lit(None)).otherwise(F.lower(F.trim(F.col("email")))))
        .withColumn("country", F.upper(F.trim(F.col("country"))))
        .withColumn("signup_date", F.to_date(F.col("signup_date")))
        .withColumn("updated_at", F.to_timestamp(F.col("updated_at")))
        .filter(F.col("customer_id").isNotNull() & (F.col("customer_id") != ""))
    )
    deduped = deduplicate_latest(cleaned, "customer_id", "updated_at")
    target = fq_table(catalog, schema, "silver_customers")
    deduped.write.format("delta").mode("overwrite").saveAsTable(target)
    return deduped.count()


def transform_products(spark: SparkSession, catalog: str, schema: str) -> int:
    raw = spark.table(fq_table(catalog, schema, "bronze_products"))
    cleaned = (
        raw.withColumn("product_id", F.trim(F.col("product_id")))
        .withColumn("unit_price_usd", F.col("unit_price_usd").cast("double"))
        .withColumn("is_active", F.col("is_active").cast("boolean"))
        .filter(F.col("product_id").isNotNull() & (F.col("unit_price_usd") > 0))
    )
    target = fq_table(catalog, schema, "silver_products")
    cleaned.write.format("delta").mode("overwrite").saveAsTable(target)
    return cleaned.count()


def transform_payment_events(spark: SparkSession, catalog: str, schema: str) -> int:
    """Flatten nested semi-structured JSON payment webhook payloads into typed columns."""
    raw = spark.table(fq_table(catalog, schema, "bronze_payment_events"))
    flattened = (
        raw.select(
            F.col("event_id"),
            F.col("order_id"),
            F.to_timestamp(F.col("event_timestamp")).alias("event_timestamp"),
            F.col("payment.method").alias("payment_method"),
            F.col("payment.provider").alias("payment_provider"),
            F.col("payment.settled").cast("boolean").alias("is_settled"),
            F.col("payment.card.brand").alias("card_brand"),
            F.col("payment.card.last4").alias("card_last4"),
            F.col("risk.score").cast("double").alias("risk_score"),
            F.size(F.coalesce(F.col("risk.flags"), F.array())).alias("risk_flag_count"),
            F.col("_ingested_at"),
        )
        .filter(F.col("order_id").isNotNull())
    )
    deduped = deduplicate_latest(flattened, "order_id", "event_timestamp")
    target = fq_table(catalog, schema, "silver_payment_events")
    deduped.write.format("delta").mode("overwrite").saveAsTable(target)
    return deduped.count()


def transform_orders_with_quarantine(spark: SparkSession, catalog: str, schema: str) -> dict[str, int]:
    """Validate orders, route invalid rows to quarantine, deduplicate valid rows, and normalize currency to USD."""
    raw_orders = spark.table(fq_table(catalog, schema, "bronze_orders"))
    fx = spark.table(fq_table(catalog, schema, "bronze_fx_rates")).select("currency", "rate_per_usd")
    payments = spark.table(fq_table(catalog, schema, "silver_payment_events")).select(
        "order_id", "payment_method", "payment_provider", "card_brand", "is_settled", "risk_score"
    )

    typed = (
        raw_orders.withColumn("order_id", F.nullif(F.trim(F.col("order_id")), F.lit("")))
        .withColumn("customer_id", F.nullif(F.trim(F.col("customer_id")), F.lit("")))
        .withColumn("product_id", F.nullif(F.trim(F.col("product_id")), F.lit("")))
        .withColumn("order_date", F.to_date(F.col("order_date")))
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("amount_local", F.col("amount_local").cast("double"))
        .withColumn("currency", F.upper(F.trim(F.col("currency"))))
        .withColumn("order_status", F.upper(F.trim(F.col("order_status"))))
        .withColumn("updated_at", F.to_timestamp(F.col("updated_at")))
    )

    # Evaluate explicit data quality validation rules
    reason = (
        F.when(F.col("order_id").isNull(), F.lit("MISSING_ORDER_ID"))
        .when(F.col("customer_id").isNull(), F.lit("MISSING_CUSTOMER_ID"))
        .when(F.col("amount_local").isNull() | (F.col("amount_local") <= 0), F.lit("NON_POSITIVE_AMOUNT"))
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), F.lit("NON_POSITIVE_QUANTITY"))
        .when(~F.col("currency").isin(ALLOWED_CURRENCIES), F.lit("UNSUPPORTED_CURRENCY"))
        .when(~F.col("order_status").isin(ALLOWED_STATUSES), F.lit("INVALID_ORDER_STATUS"))
    )

    flagged = typed.withColumn("_failure_reason", reason)

    quarantine_df = flagged.filter(F.col("_failure_reason").isNotNull())
    valid_raw_df = flagged.filter(F.col("_failure_reason").isNull()).drop("_failure_reason")

    # Deduplicate valid rows using Window function (latest updated_at wins)
    deduped_valid = deduplicate_latest(valid_raw_df, "order_id", "updated_at")

    # Enrich with FX rates (convert to USD) and flattened semi-structured payment events
    enriched = (
        deduped_valid.join(fx, on="currency", how="left")
        .withColumn("amount_usd", F.round(F.col("amount_local") / F.col("rate_per_usd"), 2))
        .join(payments, on="order_id", how="left")
        .withColumn("_silver_processed_at", F.current_timestamp())
    )

    quarantine_target = fq_table(catalog, schema, "silver_orders_quarantine")
    silver_target = fq_table(catalog, schema, "silver_orders")

    quarantine_df.write.format("delta").mode("overwrite").saveAsTable(quarantine_target)

    # Idempotent Delta MERGE when table already exists; initial overwrite on first load
    if spark.catalog.tableExists(silver_target):
        enriched.createOrReplaceTempView("_staged_silver_orders")
        spark.sql(
            f"""
            MERGE INTO {silver_target} AS tgt
            USING _staged_silver_orders AS src
            ON tgt.order_id = src.order_id
            WHEN MATCHED AND src.updated_at >= tgt.updated_at THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
    else:
        enriched.write.format("delta").mode("overwrite").saveAsTable(silver_target)

    return {
        "silver_orders_valid": enriched.count(),
        "silver_orders_quarantine": quarantine_df.count(),
    }


def run_silver_layer(spark: SparkSession, catalog: str, schema: str) -> dict[str, int]:
    """Execute Silver cleansing, flattening, quarantine routing, and deduplication."""
    results = {
        "silver_customers": transform_customers(spark, catalog, schema),
        "silver_products": transform_products(spark, catalog, schema),
        "silver_payment_events": transform_payment_events(spark, catalog, schema),
    }
    results.update(transform_orders_with_quarantine(spark, catalog, schema))
    print(f"[SILVER] Completed: {json.dumps(results)}")
    return results

