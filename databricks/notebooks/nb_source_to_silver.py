# Databricks notebook source
# MAGIC %run ./_bootstrap_path

# COMMAND ----------

dbutils.widgets.text("config_json", "")
dbutils.widgets.text("catalog", "")
config_json = dbutils.widgets.get("config_json")
catalog = dbutils.widgets.get("catalog")
assert config_json and catalog, "config_json and catalog are required"

# COMMAND ----------

import logging

from caresync.jobs import run_source_to_silver, to_exit_value
from caresync.stores import DeltaSparkStore

logging.basicConfig(level=logging.INFO)
store = DeltaSparkStore(spark, catalog)
result = run_source_to_silver(spark, store, f"/Volumes/{catalog}/landing/raw", config_json)
print(to_exit_value(result))

# COMMAND ----------

dbutils.notebook.exit(to_exit_value(result))
