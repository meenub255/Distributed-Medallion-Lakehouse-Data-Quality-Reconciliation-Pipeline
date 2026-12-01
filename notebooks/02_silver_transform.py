# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver Layer Cleansing, Flattening & Deduplication
# MAGIC Flattens semi-structured JSON events, applies Window-function deduplication, quarantines invalid records, and upserts clean Delta tables.

# COMMAND ----------

import sys
from pathlib import Path

sys.path.insert(0, str(Path.cwd().parent / "src"))

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "ecommerce_lakehouse")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

# COMMAND ----------

from lakehouse.silver import run_silver_layer

results = run_silver_layer(spark, catalog=catalog, schema=schema)
display(results)

