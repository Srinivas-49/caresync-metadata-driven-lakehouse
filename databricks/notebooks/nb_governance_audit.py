# Databricks notebook source
# MAGIC %run ./_bootstrap_path

# COMMAND ----------

dbutils.widgets.text("catalog", "")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

import datetime as dt
import os
import sys

sys.path.insert(0, os.path.join(BUNDLE_REPO_ROOT, "tools"))
from caresync import governance, operations
from metadata import load_tables

run_ts = dt.datetime.now(dt.timezone.utc)
expected = operations.expected_masks(catalog, load_tables())

actual = {
    (r["table_schema"], r["table_name"], r["column_name"])
    for r in spark.sql(f"""
        SELECT table_schema, table_name, column_name
        FROM {catalog}.information_schema.column_masks
        WHERE table_schema IN ('silver', 'gold')""").collect()
}
drift = operations.mask_drift(expected, actual)

grants = [
    (r["grantee"], r["schema_name"], r["privilege_type"])
    for r in spark.sql(f"""
        SELECT grantee, schema_name, privilege_type
        FROM {catalog}.information_schema.schema_privileges""").collect()
]
over_privileged = operations.privilege_violations(grants, governance.ANALYSTS)

# COMMAND ----------

from pyspark.sql import functions as F

findings = ([("missing_pii_mask", f"{s}.{t}.{c}") for s, t, c in drift["missing"]]
            + [("unexpected_mask", f"{s}.{t}.{c}") for s, t, c in drift["unexpected"]]
            + [("analyst_privilege_below_gold", f"{g} {p} ON {s}") for g, s, p in over_privileged])
report = (spark.createDataFrame(findings or [("none", "")], "finding STRING, detail STRING")
          .withColumn("run_ts", F.lit(run_ts).cast("timestamp")))
report.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{catalog}.ops.governance_audit")
display(report)

print(f"PII columns declared: {len(expected)} | masked: {len(expected & actual)} | findings: {len(findings)}")
blocking = [f for f in findings if f[0] in ("missing_pii_mask", "analyst_privilege_below_gold")]
if blocking:
    raise RuntimeError(f"Governance audit failed: {blocking}")
