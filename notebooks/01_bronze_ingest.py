# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze Layer Ingestion
# MAGIC Ingests structured CSV files from Unity Catalog Volumes and semi-structured JSON/API payloads into Bronze Delta tables.

# COMMAND ----------

import sys
from pathlib import Path

# Make sibling src/ importable when executed as a Databricks Bundle notebook task
sys.path.insert(0, str(Path.cwd().parent / "src"))

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "ecommerce_lakehouse")
dbutils.widgets.text("raw_volume_path", "/Volumes/main/ecommerce_lakehouse/raw_landing")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
raw_volume_path = dbutils.widgets.get("raw_volume_path")

# COMMAND ----------

from lakehouse.bronze import run_bronze_layer

counts = run_bronze_layer(spark, catalog=catalog, schema=schema, raw_volume_path=raw_volume_path)
display(counts)

