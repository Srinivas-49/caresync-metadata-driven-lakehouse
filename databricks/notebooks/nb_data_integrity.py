# Databricks notebook source
# MAGIC %run ./_bootstrap_path

# COMMAND ----------

dbutils.widgets.text("catalog", "")
dbutils.widgets.dropdown("fail_on_violation", "true", ["true", "false"])
catalog = dbutils.widgets.get("catalog")
fail_on_violation = dbutils.widgets.get("fail_on_violation") == "true"

# COMMAND ----------

import datetime as dt
import os
import sys

sys.path.insert(0, os.path.join(BUNDLE_REPO_ROOT, "tools"))
from caresync import operations
from metadata import load_tables

run_ts = dt.datetime.now(dt.timezone.utc)
rows = []
for check in operations.integrity_checks(catalog, load_tables()):
    fqn = f"{catalog}.{check.layer}.{check.table}"
    if not spark.catalog.tableExists(fqn):
        rows.append((check.layer, check.table, check.check, check.severity, None, "SKIPPED", check.sql))
        continue
    violations = spark.sql(check.sql).collect()[0]["violations"]
    rows.append((check.layer, check.table, check.check, check.severity, int(violations),
                 "PASS" if violations == 0 else "FAIL", check.sql))

# COMMAND ----------

from pyspark.sql import functions as F

schema = "layer STRING, table_name STRING, check_name STRING, severity STRING, violations BIGINT, status STRING, sql STRING"
results = spark.createDataFrame(rows, schema).withColumn("run_ts", F.lit(run_ts).cast("timestamp"))
results.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{catalog}.ops.integrity_results")
display(results.drop("sql").orderBy(F.col("status").desc(), "layer", "table_name"))

failures = [f"{r[0]}.{r[1]}:{r[2]}={r[4]}" for r in rows if r[5] == "FAIL" and r[3] == "error"]
if failures and fail_on_violation:
    raise RuntimeError(f"{len(failures)} integrity check(s) failed: {'; '.join(failures)}")
