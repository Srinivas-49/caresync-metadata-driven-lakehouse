"""Load and validate the pipeline metadata in /metadata.

Shared by the seed generator (T-SQL), the local harness (SQLite control
store) and the tests, so there is exactly one definition of every table.
"""

from __future__ import annotations

import pathlib
from dataclasses import dataclass, field
from typing import Any

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[1]
METADATA_DIR = ROOT / "metadata"

LOAD_TYPES = {"FULL", "APPEND", "MERGE", "SCD2"}
WATERMARK_TYPES = {"NONE", "COLUMN", "FILE_MODIFIED"}
RULE_TYPES = {"NOT_NULL", "ACCEPTED_VALUES", "RANGE", "REGEX", "EXPRESSION", "UNIQUE", "ROW_COUNT_MIN"}
ACTIONS = {"QUARANTINE", "WARN", "FAIL"}
GOLD_RULE_TYPES = {"UNIQUE", "ROW_COUNT_MIN", "RANGE", "NOT_NULL", "EXPRESSION", "ACCEPTED_VALUES"}


@dataclass
class TableMeta:
    table_id: int
    table_name: str
    stage: str
    load_type: str
    source_system: str | None = None
    source_schema_name: str | None = None
    source_object: str | None = None
    source_file_format: str | None = None
    watermark_type: str = "NONE"
    watermark_column: str | None = None
    merge_keys: list[str] = field(default_factory=list)
    dedupe_order_by: str | None = None
    scd2_effective_column: str | None = None
    schema_hints: dict[str, str] | None = None
    allow_schema_evolution: bool = False
    cluster_by: list[str] = field(default_factory=list)
    pii_columns: list[str] = field(default_factory=list)
    depends_on: list[str] = field(default_factory=list)
    load_priority: int = 100
    description: str | None = None
    is_active: bool = True


@dataclass
class RuleMeta:
    rule_id: int
    table_name: str
    rule_name: str
    rule_type: str
    action: str
    column_name: str | None = None
    rule_params: dict[str, Any] | None = None
    threshold_pct: float = 0.0
    is_active: bool = True


class MetadataError(ValueError):
    pass


def _csv(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        return [v.strip() for v in value.split(",") if v.strip()]
    return list(value)


def load_tables(path: pathlib.Path | None = None) -> list[TableMeta]:
    doc = yaml.safe_load((path or METADATA_DIR / "tables.yml").read_text())
    defaults = doc.get("defaults", {})
    tables: list[TableMeta] = []
    next_id = 1
    for stage_key, stage in (("source_to_silver", "SOURCE_TO_SILVER"), ("silver_to_gold", "SILVER_TO_GOLD")):
        for raw in doc.get(stage_key, []):
            item = {**defaults, **raw}
            if stage == "SILVER_TO_GOLD":
                item.setdefault("source_system", "silver")
                item.setdefault("load_type", "FULL")
            t = TableMeta(
                table_id=next_id,
                table_name=item["table_name"],
                stage=stage,
                load_type=item["load_type"],
                source_system=item.get("source_system"),
                source_schema_name=item.get("source_schema_name"),
                source_object=item.get("source_object"),
                source_file_format=item.get("source_file_format"),
                watermark_type=item.get("watermark_type", "NONE"),
                watermark_column=item.get("watermark_column"),
                merge_keys=_csv(item.get("merge_keys")),
                dedupe_order_by=item.get("dedupe_order_by"),
                scd2_effective_column=item.get("scd2_effective_column"),
                schema_hints=item.get("schema_hints"),
                allow_schema_evolution=bool(item.get("allow_schema_evolution", False)),
                cluster_by=_csv(item.get("cluster_by")),
                pii_columns=_csv(item.get("pii_columns")),
                depends_on=_csv(item.get("depends_on")),
                load_priority=int(item.get("load_priority", 100)),
                description=(item.get("description") or "").strip() or None,
                is_active=bool(item.get("is_active", True)),
            )
            tables.append(t)
            next_id += 1
    validate_tables(tables)
    return tables


def validate_tables(tables: list[TableMeta]) -> None:
    seen: set[tuple[str, str]] = set()
    silver = {t.table_name for t in tables if t.stage == "SOURCE_TO_SILVER"}
    for t in tables:
        where = f"{t.stage}/{t.table_name}"
        if (t.table_name, t.stage) in seen:
            raise MetadataError(f"{where}: duplicate table")
        seen.add((t.table_name, t.stage))
        if t.load_type not in LOAD_TYPES:
            raise MetadataError(f"{where}: bad load_type {t.load_type}")
        if t.watermark_type not in WATERMARK_TYPES:
            raise MetadataError(f"{where}: bad watermark_type {t.watermark_type}")
        if t.watermark_type == "COLUMN" and not t.watermark_column:
            raise MetadataError(f"{where}: watermark_type COLUMN needs watermark_column")
        if t.load_type in {"MERGE", "SCD2"} and not t.merge_keys:
            raise MetadataError(f"{where}: {t.load_type} needs merge_keys")
        if t.load_type == "SCD2" and not t.scd2_effective_column:
            raise MetadataError(f"{where}: SCD2 needs scd2_effective_column")
        if t.stage == "SOURCE_TO_SILVER":
            if t.source_system == "adls_csv" and not t.schema_hints:
                raise MetadataError(f"{where}: CSV sources must declare schema_hints (no inferSchema)")
            if t.source_system == "adls_csv" and t.watermark_type == "COLUMN":
                raise MetadataError(f"{where}: file sources use FILE_MODIFIED watermarks")
        else:
            missing = set(t.depends_on) - silver - {"calendar"}
            if missing:
                raise MetadataError(f"{where}: depends_on unknown tables {sorted(missing)}")


def load_rules(tables: list[TableMeta], path: pathlib.Path | None = None) -> list[RuleMeta]:
    doc = yaml.safe_load((path or METADATA_DIR / "dq_rules.yml").read_text())
    by_name = {}
    for t in tables:
        by_name.setdefault(t.table_name, t)
    rules = []
    for i, r in enumerate(doc.get("rules", []), start=1):
        if r["table"] not in by_name:
            raise MetadataError(f"rule {r['rule_name']}: unknown table {r['table']}")
        if r["rule_type"] not in RULE_TYPES:
            raise MetadataError(f"rule {r['rule_name']}: bad rule_type {r['rule_type']}")
        if r["action"] not in ACTIONS:
            raise MetadataError(f"rule {r['rule_name']}: bad action {r['action']}")
        rules.append(
            RuleMeta(
                rule_id=i,
                table_name=r["table"],
                rule_name=r["rule_name"],
                rule_type=r["rule_type"],
                action=r["action"],
                column_name=r.get("column"),
                rule_params=r.get("params"),
                threshold_pct=float(r.get("threshold_pct", 0)),
                is_active=bool(r.get("is_active", True)),
            )
        )
    names = [(r.table_name, r.rule_name) for r in rules]
    if len(names) != len(set(names)):
        raise MetadataError("duplicate (table, rule_name) in dq_rules.yml")
    return rules


def table_for_rule(tables: list[TableMeta], rule: RuleMeta) -> TableMeta:
    """Gold and silver tables never share a name, so a name resolves uniquely."""
    matches = [t for t in tables if t.table_name == rule.table_name]
    if len(matches) != 1:
        raise MetadataError(f"rule {rule.rule_name}: ambiguous table {rule.table_name}")
    return matches[0]


def gold_contracts(run_id: str) -> list[dict]:
    """Run contracts for every active gold table, built straight from YAML
    (used by the Databricks-only 'rebuild gold' job)."""
    tables = load_tables()
    rules = load_rules(tables)
    out = []
    for t in tables:
        if t.stage != "SILVER_TO_GOLD" or not t.is_active:
            continue
        out.append({
            "table_id": t.table_id, "table_name": t.table_name, "stage": t.stage, "load_type": t.load_type,
            "run_id": run_id, "merge_keys": ",".join(t.merge_keys), "description": t.description,
            "depends_on": ",".join(t.depends_on),
            "dq_rules": [{"rule_name": r.rule_name, "rule_type": r.rule_type, "column_name": r.column_name,
                          "rule_params": r.rule_params, "action": r.action, "threshold_pct": r.threshold_pct}
                         for r in rules if r.table_name == t.table_name and r.is_active],
        })
    return out
