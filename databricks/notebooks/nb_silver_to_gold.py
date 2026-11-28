# Databricks notebook source
# MAGIC %run ./_bootstrap_path

# COMMAND ----------

dbutils.widgets.text("config_json", "")
dbutils.widgets.text("catalog", "")
config_json = dbutils.widgets.get("config_json")
catalog = dbutils.widgets.get("catalog")
assert config_json and catalog, "config_json and catalog are required"

# COMMAND ----------

import os

from caresync.jobs import run_silver_to_gold, to_exit_value
from caresync.stores import DeltaSparkStore

store = DeltaSparkStore(spark, catalog)
result = run_silver_to_gold(spark, store, os.path.join(BUNDLE_DATABRICKS_ROOT, "sql", "gold"), config_json)
print(to_exit_value(result))

# COMMAND ----------

dbutils.notebook.exit(to_exit_value(result))
