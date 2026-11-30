# Databricks notebook source
# MAGIC %run ./_bootstrap_path

# COMMAND ----------

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("sla_hours", "26")
dbutils.widgets.dropdown("fail_on_breach", "true", ["true", "false"])
catalog = dbutils.widgets.get("catalog")
sla_hours = float(dbutils.widgets.get("sla_hours"))
fail_on_breach = dbutils.widgets.get("fail_on_breach") == "true"

# COMMAND ----------

import datetime as dt
import os
import sys

sys.path.insert(0, os.path.join(BUNDLE_REPO_ROOT, "tools"))
from caresync import operations
from metadata import load_tables

now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
results = []
for table in operations.managed_tables(load_tables()):
    if table.layer not in ("silver", "gold"):
        continue
    fqn = table.fqn(catalog)
    last_write = None
    if spark.catalog.tableExists(fqn):
        history = spark.sql(f"DESCRIBE HISTORY {fqn} LIMIT 100").select("timestamp", "operation").collect()
        writes = [h["timestamp"] for h in history if operations.is_data_operation(h["operation"])]
        last_write = max(writes) if writes else None
    results.append(operations.evaluate_freshness(table.layer, table.name, last_write, now, sla_hours))

# COMMAND ----------

from pyspark.sql import functions as F

report = (spark.createDataFrame(
              [(r.layer, r.table, r.last_write, r.age_hours, r.sla_hours, r.status) for r in results],
              "layer STRING, table_name STRING, last_write TIMESTAMP, age_hours DOUBLE, sla_hours DOUBLE, status STRING")
          .withColumn("checked_at", F.lit(now).cast("timestamp")))
report.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{catalog}.ops.freshness_results")
display(report.orderBy(F.col("age_hours").desc_nulls_first()))

breached = [f"{r.layer}.{r.table} ({r.age_hours} h)" for r in results if r.status == "BREACHED"]
if breached and fail_on_breach:
    raise RuntimeError(f"Freshness SLA of {sla_hours} h breached: {', '.join(breached)}")
