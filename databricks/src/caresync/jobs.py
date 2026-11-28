"""Job entry points. Notebooks and the local harness call these and nothing else.

Every job returns a JSON-serialisable result that becomes the notebook exit
value, which ADF passes to ``ctrl.usp_end_table_run``:

    {"status": "SUCCESS" | "NO_DATA", "rows_read": .., "rows_inserted": ..,
     "rows_updated": .., "rows_written": .., "rows_quarantined": ..,
     "new_watermark": "...", "dq_results": [...], "schema_changes": [...]}
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import pathlib
import re
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from . import quality, transforms
from .config import TableConfig
from .loaders import STRATEGIES, align_to_target
from .stores import TableStore

log = logging.getLogger("caresync")


def _now() -> dt.datetime:
    return dt.datetime.now(dt.UTC).replace(tzinfo=None)


def _iso(ts: str | None) -> str | None:
    return ts.replace("Z", "") if ts else ts


# =============================================================================
# SOURCE -> BRONZE -> SILVER
# =============================================================================
def run_source_to_silver(spark: SparkSession, store: TableStore, landing_root: str,
                         config: str | dict) -> dict:
    started = time.time()
    cfg = TableConfig.from_json(config)
    batch_id = cfg.run_id
    run_ts = _now()
    landing_path = f"{landing_root.rstrip('/')}/{cfg.landing_folder}"
    log.info("source_to_silver %s load_type=%s landing=%s", cfg.table_name, cfg.load_type, landing_path)

    raw = transforms.read_landing(spark, landing_path, cfg.source_file_format or
                                  ("csv" if cfg.source_system == "adls_csv" else "parquet"))
    if raw is None:
        # Nothing landed. For file feeds the window [watermark, window_end] was
        # fully listed by ADF, so it is safe to move the watermark to window_end.
        new_wm = cfg.window_end if cfg.watermark_type == "FILE_MODIFIED" else None
        return _result("NO_DATA", started, new_watermark=new_wm)

    # ---------------- bronze: raw, append-only, idempotent per batch -------
    bronze = transforms.to_bronze(raw, batch_id, run_ts)
    store.write(bronze, "bronze", cfg.table_name, "overwrite" if store.exists("bronze", cfg.table_name) else "append",
                replace_where=f"_batch_id = '{batch_id}'", merge_schema=True)
    batch = store.read("bronze", cfg.table_name).where(F.col("_batch_id") == batch_id)
    rows_read = batch.count()

    if cfg.watermark_type == "COLUMN":
        new_wm = transforms.max_as_iso(batch, cfg.watermark_column)
    elif cfg.watermark_type == "FILE_MODIFIED":
        new_wm = _iso(cfg.window_end)
    else:
        new_wm = None

    # ---------------- silver prep: standardise, type, DQ, dedupe, hash ------
    df = transforms.standardize_strings(batch.drop("_ingested_at"))
    if cfg.schema_hints:
        df, missing = transforms.apply_schema_hints(df, cfg.schema_hints)
    else:
        df = df.withColumn(transforms.RAW_COL, F.to_json(F.struct(*transforms.business_columns(df))))
        missing = []

    valid, quarantined, dq_results = quality.evaluate_rows(df, cfg.dq_rules)

    rows_quarantined = quarantined.count()
    if rows_quarantined:
        q = (quarantined.select(transforms.RAW_COL, quality.QUARANTINE_REASONS, "_batch_id", "_source_file")
             .withColumn("_quarantined_at", F.lit(run_ts).cast("timestamp"))
             .withColumn("_table_name", F.lit(cfg.table_name)))
        store.write(q, "quarantine", cfg.table_name,
                    "overwrite" if store.exists("quarantine", cfg.table_name) else "append",
                    replace_where=f"_batch_id = '{batch_id}'", merge_schema=True)

    deduped = transforms.dedupe_latest(valid, cfg.merge_keys, cfg.dedupe_order_by)
    duplicates_dropped = valid.count() - deduped.count() if cfg.merge_keys else 0

    hash_exclude = [c for c in (cfg.watermark_column, cfg.scd2_effective_column) if c]
    silver = (deduped
              .withColumn("_row_hash", transforms.row_hash_expr(transforms.hash_columns(deduped, hash_exclude)))
              .withColumn("_inserted_at", F.lit(run_ts).cast("timestamp"))
              .withColumn("_updated_at", F.lit(run_ts).cast("timestamp"))
              .drop(transforms.RAW_COL, transforms.CAST_FAILURES, "_ingest_seq"))

    silver, schema_changes = align_to_target(store, silver, cfg)
    schema_changes = [f"missing_in_batch:{c}" for c in missing] + schema_changes

    metrics = STRATEGIES[cfg.load_type](store, silver, cfg)

    return _result(
        "SUCCESS", started,
        rows_read=rows_read,
        rows_inserted=metrics.rows_inserted,
        rows_updated=metrics.rows_updated,
        rows_written=metrics.rows_written,
        rows_quarantined=rows_quarantined,
        duplicates_dropped=duplicates_dropped,
        new_watermark=new_wm,
        dq_results=dq_results,
        schema_changes=schema_changes,
    )


# =============================================================================
# SILVER -> GOLD
# =============================================================================
_REF = re.compile(r"\$\{\s*(bronze|silver|gold)\.([a-zA-Z_][a-zA-Z0-9_]*)\s*\}")


def render_sql(sql: str, store: TableStore) -> str:
    """Resolve ``${silver.patients}`` style references for the current store."""
    return _REF.sub(lambda m: store.sql_ref(m.group(1), m.group(2)), sql)


def run_silver_to_gold(spark: SparkSession, store: TableStore, sql_dir: str | pathlib.Path,
                       config: str | dict) -> dict:
    """Build a gold table, check its contract, then publish (write-audit-publish).

    The new version is only written after every FAIL rule passes, so a bad
    build never replaces the version that dashboards are reading.
    """
    started = time.time()
    cfg = TableConfig.from_json(config)
    sql_file = pathlib.Path(sql_dir) / f"{cfg.table_name}.sql"
    query = render_sql(sql_file.read_text(), store)
    df = spark.sql(query)

    dq_results = quality.evaluate_table(df, cfg.dq_rules)  # raises before publish

    n = df.count()
    # No overwriteSchema: a changed gold schema is a breaking change for BI /
    # Genie consumers and must be a deliberate migration, not a side effect.
    store.write(df, "gold", cfg.table_name, "overwrite",
                cluster_by=cfg.merge_keys or None, comment=cfg.description)
    return _result("SUCCESS", started, rows_read=n, rows_written=n, rows_inserted=n, dq_results=dq_results)


def run_reference(spark: SparkSession, store: TableStore, sql_file: str | pathlib.Path,
                  table_name: str, layer: str = "silver") -> int:
    df = spark.sql(render_sql(pathlib.Path(sql_file).read_text(), store))
    store.write(df, layer, table_name, "overwrite", overwrite_schema=True)
    return df.count()


# =============================================================================
def _result(status: str, started: float, **kw) -> dict:
    out = {
        "status": status,
        "rows_read": 0, "rows_inserted": 0, "rows_updated": 0,
        "rows_written": 0, "rows_quarantined": 0, "duplicates_dropped": 0,
        "new_watermark": None, "dq_results": [], "schema_changes": [],
    }
    out.update(kw)
    out["duration_seconds"] = round(time.time() - started, 2)
    return out


def to_exit_value(result: dict) -> str:
    """Serialise for dbutils.notebook.exit (ADF reads it as runOutput)."""
    return json.dumps(result, default=str)
