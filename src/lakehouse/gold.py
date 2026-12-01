"""Gold Layer: Curated BI Star Schema & Pre-Aggregated Analytical KPI Marts."""

from __future__ import annotations

import json
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from lakehouse.bronze import fq_table


def run_gold_layer(spark: SparkSession, catalog: str, schema: str) -> dict[str, int]:
    """Publish curated Gold BI dimension, fact, and KPI summary Delta tables."""
    customers = spark.table(fq_table(catalog, schema, "silver_customers"))
    products = spark.table(fq_table(catalog, schema, "silver_products"))
    orders = spark.table(fq_table(catalog, schema, "silver_orders"))

    # 1. Dimension tables
    dim_customers = customers.select(
        "customer_id", "customer_name", "email", "country", "segment", "signup_date"
    )
    dim_products = products.select(
        "product_id", "product_name", "category", "unit_price_usd", "is_active"
    )

    dim_customers_tbl = fq_table(catalog, schema, "gold_dim_customers")
    dim_products_tbl = fq_table(catalog, schema, "gold_dim_products")
    dim_customers.write.format("delta").mode("overwrite").saveAsTable(dim_customers_tbl)
    dim_products.write.format("delta").mode("overwrite").saveAsTable(dim_products_tbl)

    # 2. Curated Fact Orders table
    fact_orders = (
        orders.join(dim_customers.select("customer_id", "country", "segment"), on="customer_id", how="inner")
        .join(dim_products.select("product_id", "category"), on="product_id", how="inner")
        .select(
            "order_id",
            "order_date",
            "customer_id",
            "country",
            "segment",
            "product_id",
            "category",
            "quantity",
            "currency",
            "amount_local",
            "amount_usd",
            "order_status",
            "payment_method",
            "payment_provider",
            "card_brand",
            "is_settled",
            "risk_score",
        )
    )
    fact_orders_tbl = fq_table(catalog, schema, "gold_fact_orders")
    fact_orders.write.format("delta").mode("overwrite").saveAsTable(fact_orders_tbl)

    # 3. Daily Revenue KPI Mart for downstream BI dashboards
    daily_revenue = (
        fact_orders.groupBy("order_date", "country", "category")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.sum("quantity").alias("total_units_sold"),
            F.round(F.sum("amount_usd"), 2).alias("total_revenue_usd"),
            F.round(F.avg("amount_usd"), 2).alias("avg_order_value_usd"),
            F.round(F.avg("risk_score"), 3).alias("avg_risk_score"),
        )
        .orderBy("order_date", "country", "category")
    )
    daily_rev_tbl = fq_table(catalog, schema, "gold_daily_revenue")
    daily_revenue.write.format("delta").mode("overwrite").saveAsTable(daily_rev_tbl)

    # 4. Customer Lifetime Value (LTV) Mart
    customer_ltv = (
        fact_orders.filter(F.col("order_status") != "CANCELLED")
        .groupBy("customer_id", "country", "segment")
        .agg(
            F.countDistinct("order_id").alias("lifetime_orders"),
            F.round(F.sum("amount_usd"), 2).alias("lifetime_revenue_usd"),
            F.min("order_date").alias("first_order_date"),
            F.max("order_date").alias("last_order_date"),
        )
    )
    ltv_tbl = fq_table(catalog, schema, "gold_customer_ltv")
    customer_ltv.write.format("delta").mode("overwrite").saveAsTable(ltv_tbl)

    counts = {
        "gold_dim_customers": dim_customers.count(),
        "gold_dim_products": dim_products.count(),
        "gold_fact_orders": fact_orders.count(),
        "gold_daily_revenue": daily_revenue.count(),
        "gold_customer_ltv": customer_ltv.count(),
    }
    print(f"[GOLD] Completed: {json.dumps(counts)}")
    return counts

