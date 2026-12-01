# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold Layer Curated BI Marts
# MAGIC Publishes Star Schema dimensions, facts, and pre-aggregated KPI marts to Unity Catalog Delta tables for downstream BI reporting.

# COMMAND ----------

import sys
from pathlib import Path

sys.path.insert(0, str(Path.cwd().parent / "src"))

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "ecommerce_lakehouse")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

# COMMAND ----------

from lakehouse.gold import run_gold_layer

counts = run_gold_layer(spark, catalog=catalog, schema=schema)
display(counts)

