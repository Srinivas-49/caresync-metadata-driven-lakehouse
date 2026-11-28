# Databricks notebook source
# MAGIC %run ./_bootstrap_path

# COMMAND ----------

dbutils.widgets.text("catalog", "")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

import os
import sys
import uuid

sys.path.insert(0, os.path.join(BUNDLE_REPO_ROOT, "tools"))
from caresync.jobs import run_silver_to_gold
from caresync.stores import DeltaSparkStore
from metadata import gold_contracts

store = DeltaSparkStore(spark, catalog)
run_id = f"rebuild-{uuid.uuid4()}"
failures = []
for contract in gold_contracts(run_id):
    try:
        res = run_silver_to_gold(spark, store, os.path.join(BUNDLE_DATABRICKS_ROOT, "sql", "gold"), contract)
        print(contract["table_name"], res["rows_written"])
    except Exception as exc:
        failures.append(f"{contract['table_name']}: {exc}")
if failures:
    raise RuntimeError("; ".join(failures))
