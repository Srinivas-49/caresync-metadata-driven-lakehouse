"""Silver load strategies: FULL, APPEND, MERGE (SCD1) and SCD2.

Every strategy is idempotent: re-running the same batch produces the same
table (hash-checked updates, insert-only-if-absent, replaceWhere on batch).
"""

from __future__ import annotations

from dataclasses import dataclass, field

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from .config import TableConfig
from .stores import MatchedClause, MergeSpec, TableStore
from .transforms import SCD2_COLS, SILVER_META, business_columns


class SchemaContractError(RuntimeError):
    pass


@dataclass
class LoadMetrics:
    rows_written: int = 0
    rows_inserted: int = 0
    rows_updated: int = 0
    schema_changes: list[str] = field(default_factory=list)


# --------------------------------------------------------------------------- schema contract
def align_to_target(store: TableStore, df: DataFrame, cfg: TableConfig, layer: str = "silver"
                    ) -> tuple[DataFrame, list[str]]:
    """Enforce the silver schema contract for an incoming batch.

    * new column      -> added to the table if allow_schema_evolution, else fail
    * missing column  -> filled with NULL (source dropped an optional field)
    * type difference -> cast to the target type (target wins)
    """
    if not store.exists(layer, cfg.table_name):
        return df, []
    target: StructType = store.read(layer, cfg.table_name).schema
    target_business = [f for f in target.fields if not f.name.startswith("_") and f.name not in SCD2_COLS]
    target_names = {f.name for f in target_business}
    incoming = business_columns(df)
    changes: list[str] = []

    new_cols = [c for c in incoming if c not in target_names]
    if new_cols:
        if not cfg.allow_schema_evolution:
            raise SchemaContractError(
                f"{cfg.table_name}: new source column(s) {new_cols} and allow_schema_evolution=0. "
                "Approve the change by enabling evolution in metadata/tables.yml.")
        store.add_columns(layer, cfg.table_name, [df.schema[c] for c in new_cols])
        changes += [f"added:{c}" for c in new_cols]

    out = df
    for f in target_business:
        if f.name not in incoming:
            out = out.withColumn(f.name, F.lit(None).cast(f.dataType))
            changes.append(f"missing_in_source:{f.name}")
        elif out.schema[f.name].dataType != f.dataType:
            changes.append(f"cast:{f.name}:{out.schema[f.name].dataType.simpleString()}->{f.dataType.simpleString()}")
            out = out.withColumn(f.name, F.col(f"`{f.name}`").cast(f.dataType))
    return out, changes


# --------------------------------------------------------------------------- helpers
def _key_predicate(keys: list[str], source_prefix: str = "s.") -> str:
    # Identifiers are deliberately unquoted: the same predicate must parse in
    # Spark SQL (Databricks) and DataFusion SQL (delta-rs, local/CI).
    return " AND ".join(f"t.{k} = {source_prefix}{k}" for k in keys)


def _cols_for_write(df: DataFrame) -> list[str]:
    return business_columns(df) + [c for c in SILVER_META if c in df.columns]


def _create(store: TableStore, df: DataFrame, cfg: TableConfig) -> LoadMetrics:
    n = df.count()
    store.write(df, "silver", cfg.table_name, "overwrite", cluster_by=cfg.cluster_by or None,
                comment=cfg.description)
    return LoadMetrics(rows_written=n, rows_inserted=n)


# --------------------------------------------------------------------------- strategies
def load_full(store: TableStore, df: DataFrame, cfg: TableConfig) -> LoadMetrics:
    df = df.select(*_cols_for_write(df))
    if not store.exists("silver", cfg.table_name):
        return _create(store, df, cfg)
    n = df.count()
    store.write(df, "silver", cfg.table_name, "overwrite", overwrite_schema=cfg.allow_schema_evolution)
    return LoadMetrics(rows_written=n, rows_inserted=n)


def load_append(store: TableStore, df: DataFrame, cfg: TableConfig) -> LoadMetrics:
    df = df.select(*_cols_for_write(df))
    if not store.exists("silver", cfg.table_name):
        return _create(store, df, cfg)
    if not cfg.merge_keys:
        n = df.count()
        store.write(df, "silver", cfg.table_name, "append")
        return LoadMetrics(rows_written=n, rows_inserted=n)
    # Insert-only: keys already in silver are ignored (re-delivered files are harmless).
    m = store.merge(df, "silver", cfg.table_name, MergeSpec(predicate=_key_predicate(cfg.merge_keys)))
    return LoadMetrics(rows_written=m.inserted, rows_inserted=m.inserted)


def load_merge(store: TableStore, df: DataFrame, cfg: TableConfig) -> LoadMetrics:
    """SCD1 upsert. Only rows whose content hash changed are rewritten."""
    df = df.select(*_cols_for_write(df))
    if not store.exists("silver", cfg.table_name):
        return _create(store, df, cfg)
    update_cols = [c for c in _cols_for_write(df) if c not in cfg.merge_keys and c != "_inserted_at"]
    spec = MergeSpec(
        predicate=_key_predicate(cfg.merge_keys),
        matched=[MatchedClause(condition="t._row_hash <> s._row_hash",
                               set={c: f"s.{c}" for c in update_cols})],
        insert_values=None,
    )
    m = store.merge(df, "silver", cfg.table_name, spec)
    return LoadMetrics(rows_written=m.inserted + m.updated, rows_inserted=m.inserted, rows_updated=m.updated)


def load_scd2(store: TableStore, df: DataFrame, cfg: TableConfig) -> LoadMetrics:
    """SCD Type 2 using the 'staged updates' single-MERGE pattern.

    For every incoming key whose hash differs from the current version we
    stage the row twice:
      1. with merge keys populated  -> matches the current row -> expire it
      2. with merge keys NULL       -> never matches            -> insert new version
    New keys only appear once and are inserted. Unchanged rows are no-ops.
    One atomic MERGE = no window where a key has zero or two current rows.
    """
    keys = cfg.merge_keys
    eff_col = cfg.scd2_effective_column
    base = (df.withColumn("effective_from", F.coalesce(F.col(eff_col).cast("timestamp"), F.col("_inserted_at")))
              .withColumn("effective_to", F.lit(None).cast("timestamp"))
              .withColumn("is_current", F.lit(True)))
    cols = _cols_for_write(base) + SCD2_COLS
    base = base.select(*cols)

    if not store.exists("silver", cfg.table_name):
        return _create(store, base, cfg)

    current = (store.read("silver", cfg.table_name).where("is_current")
               .select(*keys, F.col("_row_hash").alias("_cur_hash")))
    changed = (base.join(current, keys, "inner").where("_row_hash <> _cur_hash").select(*cols))

    mk = [f"_mk_{k}" for k in keys]
    staged_match = base.select(*cols, *[F.col(k).alias(m) for k, m in zip(keys, mk, strict=True)])
    staged_insert = changed.select(*cols, *[F.lit(None).cast(base.schema[k].dataType).alias(m)
                                            for k, m in zip(keys, mk, strict=True)])
    staged = staged_match.unionByName(staged_insert)

    predicate = " AND ".join(f"t.{k} = s.{m}" for k, m in zip(keys, mk, strict=True)) + " AND t.is_current = true"
    spec = MergeSpec(
        predicate=predicate,
        matched=[MatchedClause(
            condition="t._row_hash <> s._row_hash",
            set={"is_current": "false", "effective_to": "s.effective_from", "_updated_at": "s._updated_at"},
        )],
        insert_values={c: f"s.{c}" for c in cols},
    )
    m = store.merge(staged, "silver", cfg.table_name, spec)
    return LoadMetrics(rows_written=m.inserted + m.updated, rows_inserted=m.inserted, rows_updated=m.updated)


STRATEGIES = {"FULL": load_full, "APPEND": load_append, "MERGE": load_merge, "SCD2": load_scd2}
