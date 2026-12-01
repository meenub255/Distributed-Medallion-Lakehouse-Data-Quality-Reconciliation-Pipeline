# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Automated Data Profiling, Anomaly Detection & SQL Reconciliation
# MAGIC Runs column profiling, 7-day rolling Window z-score anomaly detection, and Bronze-Silver-Gold SQL reconciliation checks.

# COMMAND ----------

import sys
from pathlib import Path

sys.path.insert(0, str(Path.cwd().parent / "src"))

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "ecommerce_lakehouse")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

# COMMAND ----------

from lakehouse.quality import run_quality_suite

summary = run_quality_suite(spark, catalog=catalog, schema=schema)
display(summary)

