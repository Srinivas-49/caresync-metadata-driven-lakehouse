"""Table storage abstraction.

All load logic (dedupe, DQ, SCD2 staging, hashing) is plain Spark and is
shared. Only the last step — physically writing a Delta table — differs:

* ``DeltaSparkStore``  Databricks / Unity Catalog. Delta Lake via Spark
                       (``MERGE INTO``, liquid clustering, CDF, comments).
* ``DeltaRsStore``     Local development & CI. Real Delta tables on the
                       local filesystem via delta-rs (``deltalake``), so the
                       MERGE semantics under test are Delta's, not a mock.

Both accept the same ``MergeSpec`` (SQL predicate + update/insert
expressions using aliases ``t`` = target and ``s`` = source).
"""

from __future__ import annotations

import pathlib
from abc import ABC, abstractmethod
from dataclasses import dataclass, field

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructField

LAYERS = ("bronze", "silver", "gold", "quarantine")


@dataclass
class MatchedClause:
    set: dict[str, str]
    condition: str | None = None


@dataclass
class MergeSpec:
    predicate: str
    matched: list[MatchedClause] = field(default_factory=list)
    insert_values: dict[str, str] | None = None  # None => insert all columns
    insert_condition: str | None = None


@dataclass
class MergeMetrics:
    inserted: int = 0
    updated: int = 0


class TableStore(ABC):
    def __init__(self, spark: SparkSession, catalog: str):
        self.spark = spark
        self.catalog = catalog

    # ---- naming ---------------------------------------------------------
    def fqn(self, layer: str, name: str) -> str:
        if layer not in LAYERS:
            raise ValueError(f"unknown layer {layer}")
        return f"{self.catalog}.{layer}.{name}"

    # ---- contract -------------------------------------------------------
    @abstractmethod
    def exists(self, layer: str, name: str) -> bool: ...

    @abstractmethod
    def read(self, layer: str, name: str) -> DataFrame: ...

    @abstractmethod
    def write(
        self,
        df: DataFrame,
        layer: str,
        name: str,
        mode: str,
        *,
        replace_where: str | None = None,
        merge_schema: bool = False,
        overwrite_schema: bool = False,
        cluster_by: list[str] | None = None,
        comment: str | None = None,
    ) -> None: ...

    @abstractmethod
    def add_columns(self, layer: str, name: str, fields: list[StructField]) -> None: ...

    @abstractmethod
    def merge(self, df: DataFrame, layer: str, name: str, spec: MergeSpec) -> MergeMetrics: ...

    @abstractmethod
    def sql_ref(self, layer: str, name: str) -> str:
        """Name to use for this table inside a Spark SQL statement."""


# =============================================================================
# Databricks
# =============================================================================
class DeltaSparkStore(TableStore):
    """Unity Catalog managed Delta tables."""

    SILVER_PROPERTIES = {
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
    }

    def exists(self, layer: str, name: str) -> bool:
        return self.spark.catalog.tableExists(self.fqn(layer, name))

    def read(self, layer: str, name: str) -> DataFrame:
        return self.spark.read.table(self.fqn(layer, name))

    def write(self, df, layer, name, mode, *, replace_where=None, merge_schema=False,
              overwrite_schema=False, cluster_by=None, comment=None):
        fqn = self.fqn(layer, name)
        if not self.exists(layer, name):
            writer = df.writeTo(fqn).using("delta")
            if cluster_by:
                writer = writer.clusterBy(*cluster_by)
            if layer in ("silver", "gold"):
                for k, v in self.SILVER_PROPERTIES.items():
                    writer = writer.tableProperty(k, v)
            writer.create()
        else:
            w = df.write.format("delta").mode(mode)
            if replace_where:
                w = w.option("replaceWhere", replace_where)
            if merge_schema:
                w = w.option("mergeSchema", "true")
            if overwrite_schema:
                w = w.option("overwriteSchema", "true")
            w.saveAsTable(fqn)
        if comment:
            self.spark.sql(f"COMMENT ON TABLE {fqn} IS {_sql_str(comment)}")

    def add_columns(self, layer, name, fields):
        if not fields:
            return
        cols = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in fields)
        self.spark.sql(f"ALTER TABLE {self.fqn(layer, name)} ADD COLUMNS ({cols})")

    def merge(self, df, layer, name, spec):
        from delta.tables import DeltaTable

        target = DeltaTable.forName(self.spark, self.fqn(layer, name))
        builder = target.alias("t").merge(df.alias("s"), spec.predicate)
        for clause in spec.matched:
            builder = builder.whenMatchedUpdate(condition=clause.condition, set=clause.set)
        if spec.insert_values is None:
            builder = builder.whenNotMatchedInsertAll(condition=spec.insert_condition)
        else:
            builder = builder.whenNotMatchedInsert(condition=spec.insert_condition, values=spec.insert_values)
        builder.execute()
        metrics = target.history(1).select("operationMetrics").collect()[0][0] or {}
        return MergeMetrics(
            inserted=int(metrics.get("numTargetRowsInserted", 0)),
            updated=int(metrics.get("numTargetRowsUpdated", 0)),
        )

    def sql_ref(self, layer, name):
        return self.fqn(layer, name)


# =============================================================================
# Local / CI
# =============================================================================
class DeltaRsStore(TableStore):
    """Delta tables on local disk via delta-rs. ``<root>/<layer>/<table>``."""

    def __init__(self, spark: SparkSession, catalog: str, root: str | pathlib.Path):
        super().__init__(spark, catalog)
        self.root = pathlib.Path(root)

    def path(self, layer: str, name: str) -> str:
        self.fqn(layer, name)  # validates layer
        return str(self.root / layer / name)

    def exists(self, layer, name):
        from deltalake import DeltaTable

        return DeltaTable.is_deltatable(self.path(layer, name))

    def _arrow(self, df: DataFrame):
        import pyarrow as pa

        table = df.toArrow()
        # Spark marks literal/derived columns non-nullable; Delta tables we
        # create must stay nullable so later batches with NULLs are accepted.
        schema = pa.schema([f.with_nullable(True) for f in table.schema])
        return table.cast(schema)

    def read(self, layer, name):
        from deltalake import DeltaTable

        table = DeltaTable(self.path(layer, name)).to_pyarrow_dataset().to_table()
        return self.spark.createDataFrame(table)

    def write(self, df, layer, name, mode, *, replace_where=None, merge_schema=False,
              overwrite_schema=False, cluster_by=None, comment=None):
        from deltalake import write_deltalake

        schema_mode = "overwrite" if overwrite_schema else ("merge" if merge_schema else None)
        kwargs = {"mode": mode, "schema_mode": schema_mode}
        if replace_where and self.exists(layer, name):
            kwargs["predicate"] = replace_where
        if comment:
            kwargs["description"] = comment
        write_deltalake(self.path(layer, name), self._arrow(df), **kwargs)

    def add_columns(self, layer, name, fields):
        if not fields:
            return
        from deltalake import DeltaTable, Field

        dt = DeltaTable(self.path(layer, name))
        dt.alter.add_columns([Field(f.name, _delta_type(f.dataType.simpleString()), nullable=True) for f in fields])

    def merge(self, df, layer, name, spec):
        from deltalake import DeltaTable

        builder = DeltaTable(self.path(layer, name)).merge(
            source=self._arrow(df), predicate=spec.predicate, source_alias="s", target_alias="t"
        )
        for clause in spec.matched:
            builder = builder.when_matched_update(updates=clause.set, predicate=clause.condition)
        if spec.insert_values is None:
            builder = builder.when_not_matched_insert_all(predicate=spec.insert_condition)
        else:
            builder = builder.when_not_matched_insert(updates=spec.insert_values, predicate=spec.insert_condition)
        m = builder.execute()
        return MergeMetrics(inserted=int(m.get("num_target_rows_inserted", 0)),
                            updated=int(m.get("num_target_rows_updated", 0)))

    def sql_ref(self, layer, name):
        view = f"{layer}__{name}"
        self.read(layer, name).createOrReplaceTempView(view)
        return view


def _sql_str(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _delta_type(spark_type: str):
    """Map a Spark simpleString type to a delta-rs schema type."""
    from deltalake.schema import PrimitiveType

    mapping = {"int": "integer", "bigint": "long", "smallint": "short", "tinyint": "byte",
               "timestamp": "timestamp", "timestamp_ntz": "timestamp_ntz"}
    return PrimitiveType(mapping.get(spark_type, spark_type))
