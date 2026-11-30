# Databricks notebook source
# MAGIC %run ./_bootstrap_path

# COMMAND ----------

dbutils.widgets.text("catalog", "")
dbutils.widgets.dropdown("vacuum", "true", ["true", "false"])
dbutils.widgets.text("retain_hours", "168")
catalog = dbutils.widgets.get("catalog")
vacuum = dbutils.widgets.get("vacuum") == "true"
retain_hours = int(dbutils.widgets.get("retain_hours"))

# COMMAND ----------

import datetime as dt
import os
import sys
import time

sys.path.insert(0, os.path.join(BUNDLE_REPO_ROOT, "tools"))
from caresync import operations
from metadata import load_tables

run_ts = dt.datetime.now(dt.timezone.utc)
results = []
for table in operations.managed_tables(load_tables()):
    fqn = table.fqn(catalog)
    if not spark.catalog.tableExists(fqn):
        results.append((fqn, "SKIPPED", 0.0, "table not created yet"))
        continue
    started = time.monotonic()
    try:
        for stmt in operations.maintenance_statements(catalog, table, vacuum=vacuum, retain_hours=retain_hours):
            spark.sql(stmt)
        results.append((fqn, "SUCCESS", round(time.monotonic() - started, 1), ""))
    except Exception as exc:
        results.append((fqn, "FAILED", round(time.monotonic() - started, 1), str(exc)[:1000]))

# COMMAND ----------

from pyspark.sql import functions as F

report = (spark.createDataFrame(results, "table_name STRING, status STRING, seconds DOUBLE, detail STRING")
          .withColumn("run_ts", F.lit(run_ts).cast("timestamp")))
report.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{catalog}.ops.maintenance_log")
display(report.orderBy("status", "table_name"))

failed = [r[0] for r in results if r[1] == "FAILED"]
if failed:
    raise RuntimeError(f"Maintenance failed for {len(failed)} table(s): {', '.join(failed)}")
