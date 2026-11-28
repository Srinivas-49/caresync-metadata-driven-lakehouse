"""Pure Spark transformations shared by every table (unit-tested locally)."""

from __future__ import annotations

import pathlib

from pyspark.errors import AnalysisException
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

# Framework-owned columns. Source columns must not start with "_".
BRONZE_META = ["_batch_id", "_source_file", "_ingested_at", "_ingest_seq"]
SILVER_META = ["_row_hash", "_batch_id", "_source_file", "_inserted_at", "_updated_at"]
SCD2_COLS = ["effective_from", "effective_to", "is_current"]
RAW_COL = "_raw"
CAST_FAILURES = "_cast_failures"


def business_columns(df: DataFrame) -> list[str]:
    reserved = set(SCD2_COLS)
    return [c for c in df.columns if not c.startswith("_") and c not in reserved]


# --------------------------------------------------------------------------- landing
def read_landing(spark: SparkSession, path: str, file_format: str | None) -> DataFrame | None:
    """Read one landing batch folder. Returns None when nothing landed.

    CSV is read with every column as STRING (no inferSchema): bronze keeps the
    data exactly as delivered and typing happens explicitly in silver via the
    table's ``schema_hints``, where bad values are caught and quarantined.
    """
    fmt = (file_format or "parquet").lower()
    # Unity Catalog Volumes (/Volumes/...) and local paths are POSIX-visible:
    # check cheaply first instead of letting Spark throw on an empty batch.
    if not path.startswith(("abfss:", "s3:", "gs:", "dbfs:")):
        folder = pathlib.Path(path)
        if not folder.is_dir() or not any(p.is_file() and not p.name.startswith((".", "_"))
                                          for p in folder.rglob("*")):
            return None
    try:
        if fmt == "csv":
            df = (spark.read.format("csv")
                  .option("header", "true")
                  .option("inferSchema", "false")
                  .option("escape", '"')
                  .option("mode", "PERMISSIVE")
                  .load(path))
        elif fmt in ("parquet", "json"):
            df = spark.read.format(fmt).load(path)
        else:
            raise ValueError(f"unsupported source_file_format {file_format!r}")
        df = df.withColumn("_source_file", F.col("_metadata.file_path"))
        if not df.columns or df.limit(1).count() == 0:
            return None
        return df
    except AnalysisException as exc:
        msg = str(exc)
        if any(k in msg for k in ("PATH_NOT_FOUND", "UNABLE_TO_INFER_SCHEMA", "Path does not exist")):
            return None
        raise


def to_bronze(df: DataFrame, batch_id: str, ingested_at) -> DataFrame:
    return (df.withColumn("_batch_id", F.lit(batch_id))
              .withColumn("_ingested_at", F.lit(ingested_at).cast("timestamp"))
              .withColumn("_ingest_seq", F.monotonically_increasing_id()))


# --------------------------------------------------------------------------- typing
def standardize_strings(df: DataFrame) -> DataFrame:
    """Trim string columns and turn empty strings into NULL."""
    out = df
    for f in df.schema.fields:
        if isinstance(f.dataType, StringType) and not f.name.startswith("_"):
            trimmed = F.trim(F.col(f.name))
            out = out.withColumn(f.name, F.when(trimmed == "", None).otherwise(trimmed))
    return out


def apply_schema_hints(df: DataFrame, hints: dict[str, str]) -> tuple[DataFrame, list[str]]:
    """Cast columns to their declared types with try_cast.

    Adds ``_raw`` (the row as delivered, JSON) and ``_cast_failures``
    (names of columns whose non-null value could not be cast).
    Returns the frame and the hinted columns that are missing from the batch.
    """
    # Everything is computed in ONE projection over the original columns.
    # (Chaining withColumn(c, cast(c)) and then checking c afterwards would
    # compare the already-cast value and silently miss every cast failure.)
    cols = business_columns(df)
    missing = [c for c in hints if c not in df.columns]
    failures: list[Column] = []
    projected: list[Column] = []
    for c in df.columns:
        if c in hints:
            casted = F.expr(f"try_cast(`{c}` AS {hints[c]})")
            failures.append(F.when(F.col(f"`{c}`").isNotNull() & casted.isNull(), F.lit(c)))
            projected.append(casted.alias(c))
        else:
            projected.append(F.col(f"`{c}`"))
    projected += [F.lit(None).cast(hints[c]).alias(c) for c in missing]
    fail_arr = F.filter(F.array(*failures), lambda x: x.isNotNull()) if failures else F.array().cast("array<string>")
    raw = F.to_json(F.struct(*[F.col(f"`{c}`") for c in cols]))
    out = df.select(*projected, raw.alias(RAW_COL), fail_arr.alias(CAST_FAILURES))
    return out, missing


# --------------------------------------------------------------------------- dedupe / hash
def dedupe_latest(df: DataFrame, keys: list[str], order_by: str | None) -> DataFrame:
    """Keep exactly one row per business key: the latest by ``order_by``,
    ties broken by delivery order (later file / later line wins)."""
    if not keys:
        return df
    order = []
    if order_by:
        order.append(F.col(order_by).desc_nulls_last())
    if "_source_file" in df.columns:
        order.append(F.col("_source_file").desc())
    if "_ingest_seq" in df.columns:
        order.append(F.col("_ingest_seq").desc())
    w = Window.partitionBy(*keys).orderBy(*order) if order else Window.partitionBy(*keys).orderBy(F.lit(1))
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def row_hash_expr(columns: list[str]) -> Column:
    """Stable SHA-256 over business columns; NULL-safe and order-fixed."""
    parts = [F.coalesce(F.col(f"`{c}`").cast("string"), F.lit("∅")) for c in sorted(columns)]
    return F.sha2(F.concat_ws("␟", *parts), 256)


def hash_columns(df: DataFrame, exclude: list[str] | None = None) -> list[str]:
    exclude_set = set(exclude or [])
    return [c for c in business_columns(df) if c not in exclude_set]


def max_as_iso(df: DataFrame, column: str) -> str | None:
    row = df.select(F.date_format(F.max(column).cast("timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS").alias("m")).first()
    return row["m"] if row else None
