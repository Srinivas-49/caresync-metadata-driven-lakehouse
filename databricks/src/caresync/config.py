"""Run contract between the orchestrator (ADF) and the Databricks jobs.

ADF calls ``ctrl.usp_start_table_run`` which returns one JSON document per
table (see sql/control/02_procedures.sql). That document is passed verbatim
to the notebook as the ``config_json`` parameter and parsed here, so the
notebooks never talk to the control database and can be tested offline.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

LOAD_TYPES = ("FULL", "APPEND", "MERGE", "SCD2")
WATERMARK_TYPES = ("NONE", "COLUMN", "FILE_MODIFIED")


class ConfigError(ValueError):
    """The run contract is invalid; fail fast before touching any data."""


def _csv(value: Any) -> list[str]:
    if value is None or value == "":
        return []
    if isinstance(value, (list, tuple)):
        return [str(v).strip() for v in value if str(v).strip()]
    return [v.strip() for v in str(value).split(",") if v.strip()]


@dataclass(frozen=True)
class DQRule:
    rule_name: str
    rule_type: str
    action: str
    column_name: str | None = None
    params: dict[str, Any] = field(default_factory=dict)
    threshold_pct: float = 0.0
    rule_id: int | None = None

    @property
    def columns(self) -> list[str]:
        return _csv(self.column_name)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> DQRule:
        params = d.get("rule_params") or d.get("params") or {}
        if isinstance(params, str):
            params = json.loads(params)
        return cls(
            rule_id=d.get("rule_id"),
            rule_name=d["rule_name"],
            rule_type=d["rule_type"].upper(),
            action=d["action"].upper(),
            column_name=d.get("column_name") or d.get("column"),
            params=params,
            threshold_pct=float(d.get("threshold_pct") or 0),
        )


@dataclass(frozen=True)
class TableConfig:
    table_id: int
    table_name: str
    stage: str
    load_type: str
    run_id: str
    source_system: str | None = None
    source_object: str | None = None
    source_file_format: str | None = None
    watermark_type: str = "NONE"
    watermark_column: str | None = None
    watermark_from: str | None = None
    window_end: str | None = None
    landing_folder: str | None = None
    merge_keys: list[str] = field(default_factory=list)
    dedupe_order_by: str | None = None
    scd2_effective_column: str | None = None
    schema_hints: dict[str, str] = field(default_factory=dict)
    allow_schema_evolution: bool = False
    cluster_by: list[str] = field(default_factory=list)
    pii_columns: list[str] = field(default_factory=list)
    depends_on: list[str] = field(default_factory=list)
    description: str | None = None
    dq_rules: list[DQRule] = field(default_factory=list)

    # ------------------------------------------------------------------ parse
    @classmethod
    def from_json(cls, payload: str | dict[str, Any]) -> TableConfig:
        d = json.loads(payload) if isinstance(payload, str) else dict(payload)
        hints = d.get("schema_hints") or {}
        if isinstance(hints, str):
            hints = json.loads(hints)
        cfg = cls(
            table_id=int(d["table_id"]),
            table_name=d["table_name"],
            stage=d.get("stage", "SOURCE_TO_SILVER"),
            load_type=(d.get("load_type") or "FULL").upper(),
            run_id=str(d.get("run_id") or "manual"),
            source_system=d.get("source_system"),
            source_object=d.get("source_object"),
            source_file_format=(d.get("source_file_format") or None),
            watermark_type=(d.get("watermark_type") or "NONE").upper(),
            watermark_column=d.get("watermark_column"),
            watermark_from=d.get("watermark_from"),
            window_end=d.get("window_end"),
            landing_folder=d.get("landing_folder"),
            merge_keys=_csv(d.get("merge_keys")),
            dedupe_order_by=d.get("dedupe_order_by"),
            scd2_effective_column=d.get("scd2_effective_column"),
            schema_hints=dict(hints),
            allow_schema_evolution=bool(d.get("allow_schema_evolution") or False),
            cluster_by=_csv(d.get("cluster_by")),
            pii_columns=_csv(d.get("pii_columns")),
            depends_on=_csv(d.get("depends_on")),
            description=d.get("description"),
            dq_rules=[DQRule.from_dict(r) for r in (d.get("dq_rules") or [])],
        )
        cfg.validate()
        return cfg

    # --------------------------------------------------------------- validate
    def validate(self) -> None:
        if self.load_type not in LOAD_TYPES:
            raise ConfigError(f"{self.table_name}: unsupported load_type {self.load_type!r}")
        if self.watermark_type not in WATERMARK_TYPES:
            raise ConfigError(f"{self.table_name}: unsupported watermark_type {self.watermark_type!r}")
        if self.load_type in ("MERGE", "SCD2") and not self.merge_keys:
            raise ConfigError(f"{self.table_name}: {self.load_type} requires merge_keys")
        if self.load_type == "SCD2" and not self.scd2_effective_column:
            raise ConfigError(f"{self.table_name}: SCD2 requires scd2_effective_column")
        if self.watermark_type == "COLUMN" and not self.watermark_column:
            raise ConfigError(f"{self.table_name}: COLUMN watermark requires watermark_column")
        if self.stage == "SOURCE_TO_SILVER" and not self.landing_folder:
            raise ConfigError(f"{self.table_name}: landing_folder missing from run contract")
