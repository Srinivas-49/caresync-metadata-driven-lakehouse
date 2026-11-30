# Databricks notebook source
# MAGIC %run ./_bootstrap_path

# COMMAND ----------

dbutils.widgets.text("catalog", "")
dbutils.widgets.dropdown("layer", "silver", ["bronze", "silver", "quarantine", "gold"])
dbutils.widgets.text("table_name", "")
dbutils.widgets.text("version", "")
dbutils.widgets.text("timestamp", "")
dbutils.widgets.dropdown("dry_run", "true", ["true", "false"])
catalog = dbutils.widgets.get("catalog")
layer = dbutils.widgets.get("layer")
table_name = dbutils.widgets.get("table_name")
version = int(dbutils.widgets.get("version")) if dbutils.widgets.get("version") else None
timestamp = dbutils.widgets.get("timestamp") or None
dry_run = dbutils.widgets.get("dry_run") == "true"

# COMMAND ----------

import datetime as dt
import os
import sys

sys.path.insert(0, os.path.join(BUNDLE_REPO_ROOT, "tools"))
from caresync import operations
from metadata import load_tables

managed = {(t.layer, t.name) for t in operations.managed_tables(load_tables())}
if (layer, table_name) not in managed:
    raise ValueError(f"{layer}.{table_name} is not a table managed by the CareSync metadata")

fqn = f"{catalog}.{layer}.{table_name}"
stmt = operations.restore_statement(fqn, version=version, timestamp=timestamp)
display(spark.sql(f"DESCRIBE HISTORY {fqn} LIMIT 20")
        .select("version", "timestamp", "operation", "operationMetrics", "userName"))

# COMMAND ----------

target = f"VERSION AS OF {version}" if version is not None else f"TIMESTAMP AS OF '{timestamp}'"
current_rows = spark.table(fqn).count()
target_rows = spark.sql(f"SELECT count(*) AS n FROM {fqn} {target}").collect()[0]["n"]
print(f"{fqn}: current rows {current_rows:,} -> rows after restore {target_rows:,}")
print(f"Planned: {stmt}")

# COMMAND ----------

from pyspark.sql import functions as F

if dry_run:
    print("Dry run: nothing changed. Re-run with dry_run=false to restore.")
else:
    before = spark.sql(f"DESCRIBE HISTORY {fqn} LIMIT 1").collect()[0]["version"]
    metrics = spark.sql(stmt).collect()
    log = spark.createDataFrame(
        [(fqn, stmt, int(before), int(current_rows), int(target_rows), str(metrics[0].asDict() if metrics else {}))],
        "table_name STRING, statement STRING, version_before BIGINT, rows_before BIGINT, rows_after BIGINT, metrics STRING",
    ).withColumn("restored_at", F.lit(dt.datetime.now(dt.timezone.utc)).cast("timestamp"))
    log.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{catalog}.ops.restore_log")
    print(f"Restored {fqn}. The previous state is still available at version {before}.")
