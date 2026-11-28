# Databricks notebook source
# MAGIC %md
# MAGIC # nb_platform_setup — idempotent Unity Catalog setup (run by the bundle on every deploy)
# MAGIC
# MAGIC 1. catalog, schemas, landing volume, masking functions
# MAGIC 2. reference data (`silver.calendar`)
# MAGIC 3. grants + column masks generated from `pii_columns` in `metadata/tables.yml`

# COMMAND ----------

# MAGIC %run ./_bootstrap_path

# COMMAND ----------

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("landing_location", "")
dbutils.widgets.dropdown("apply_grants", "true", ["true", "false"])
catalog = dbutils.widgets.get("catalog")
landing_location = dbutils.widgets.get("landing_location") or None
apply_grants = dbutils.widgets.get("apply_grants") == "true"

# COMMAND ----------

import os

import yaml
from caresync import governance
from caresync.jobs import run_reference
from caresync.stores import DeltaSparkStore

for stmt in governance.bootstrap_statements(catalog, landing_location):
    print(stmt.splitlines()[0])
    spark.sql(stmt)

store = DeltaSparkStore(spark, catalog)
n = run_reference(spark, store, os.path.join(BUNDLE_DATABRICKS_ROOT, "sql", "reference", "calendar.sql"), "calendar")
print(f"silver.calendar: {n} rows")

# COMMAND ----------

if apply_grants:
    for stmt in governance.grant_statements(catalog):
        spark.sql(stmt)

    meta = yaml.safe_load(open(os.path.join(BUNDLE_REPO_ROOT, "metadata", "tables.yml")))
    pii = []
    for stage, layer in (("source_to_silver", "silver"), ("silver_to_gold", "gold")):
        for t in meta.get(stage, []):
            if t.get("pii_columns") and spark.catalog.tableExists(f"{catalog}.{layer}.{t['table_name']}"):
                schema = dict(spark.table(f"{catalog}.{layer}.{t['table_name']}").dtypes)
                pii.append(governance.PiiTable(layer, t["table_name"], {c: schema[c] for c in t["pii_columns"]}))
    for stmt in governance.mask_statements(catalog, pii):
        print(stmt)
        spark.sql(stmt)
