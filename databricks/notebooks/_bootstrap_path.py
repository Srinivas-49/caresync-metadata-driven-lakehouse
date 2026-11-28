# Databricks notebook source

# COMMAND ----------

import os
import sys

BUNDLE_DATABRICKS_ROOT = os.path.abspath(os.path.join(os.getcwd(), ".."))
BUNDLE_REPO_ROOT = os.path.abspath(os.path.join(BUNDLE_DATABRICKS_ROOT, ".."))
SRC = os.path.join(BUNDLE_DATABRICKS_ROOT, "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)
