# Databricks notebook source
# MAGIC %md
# MAGIC # nb_rebuild_gold — rebuild all gold tables from metadata (no ADF needed)

# COMMAND ----------

# MAGIC %run ./_bootstrap_path

# COMMAND ----------

dbutils.widgets.text("catalog", "")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

import os
import sys
import uuid

sys.path.insert(0, os.path.join(BUNDLE_REPO_ROOT, "tools"))
from caresync.jobs import run_silver_to_gold  # noqa: E402
from caresync.stores import DeltaSparkStore  # noqa: E402
from metadata import gold_contracts  # noqa: E402

store = DeltaSparkStore(spark, catalog)
run_id = f"rebuild-{uuid.uuid4()}"
failures = []
for contract in gold_contracts(run_id):
    try:
        res = run_silver_to_gold(spark, store, os.path.join(BUNDLE_DATABRICKS_ROOT, "sql", "gold"), contract)
        print(contract["table_name"], res["rows_written"])
    except Exception as exc:  # keep going, report all failures at the end
        failures.append(f"{contract['table_name']}: {exc}")
if failures:
    raise RuntimeError("; ".join(failures))
