# Databricks notebook source
# MAGIC %md
# MAGIC # nb_source_to_silver — generic loader for every source table
# MAGIC
# MAGIC Called by ADF `PL_SOURCE_TO_SILVER` once per table. All behaviour comes from
# MAGIC `config_json` (built by `ctrl.usp_start_table_run`); there is no table-specific code.
# MAGIC
# MAGIC landing (UC volume) → **bronze** (append-only, idempotent per batch) →
# MAGIC standardise → type (schema hints) → **DQ** (quarantine / warn / fail) →
# MAGIC dedupe → hash → schema contract → **silver** (FULL / APPEND / MERGE / SCD2)
# MAGIC
# MAGIC Exit value: JSON metrics consumed by `ctrl.usp_end_table_run`.

# COMMAND ----------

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
