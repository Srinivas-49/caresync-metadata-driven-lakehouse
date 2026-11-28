# Databricks notebook source
# MAGIC %md
# MAGIC Shared setup: makes the bundle's `src/` importable and exposes the
# MAGIC deployment root. Included by every notebook with `%run ./_bootstrap_path`.

# COMMAND ----------

import os
import sys

# Notebooks deployed by the Asset Bundle live in <root>/databricks/notebooks;
# the cwd of a workspace-file notebook is its own folder.
BUNDLE_DATABRICKS_ROOT = os.path.abspath(os.path.join(os.getcwd(), ".."))
BUNDLE_REPO_ROOT = os.path.abspath(os.path.join(BUNDLE_DATABRICKS_ROOT, ".."))
SRC = os.path.join(BUNDLE_DATABRICKS_ROOT, "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)
