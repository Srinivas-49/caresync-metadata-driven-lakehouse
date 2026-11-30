from __future__ import annotations

import datetime as dt
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Protocol

MIN_VACUUM_RETAIN_HOURS = 168
SOURCE_LAYERS = ("bronze", "silver", "quarantine")
RESTRICTED_SCHEMAS = ("bronze", "silver", "quarantine", "landing", "ops")
DATA_OPERATION_MARKERS = ("WRITE", "MERGE", "CREATE", "REPLACE", "DELETE", "UPDATE", "TRUNCATE", "RESTORE")


class TableLike(Protocol):
    table_name: str
    stage: str
    load_type: str
    merge_keys: list[str]
    is_active: bool


@dataclass(frozen=True)
class ManagedTable:
    layer: str
    name: str
    stage: str

    def fqn(self, catalog: str) -> str:
        return f"{catalog}.{self.layer}.{self.name}"


@dataclass(frozen=True)
class IntegrityCheck:
    layer: str
    table: str
    check: str
    severity: str
    sql: str


@dataclass(frozen=True)
class FreshnessResult:
    layer: str
    table: str
    last_write: dt.datetime | None
    age_hours: float | None
    sla_hours: float
    status: str


def managed_tables(tables: Iterable[TableLike]) -> list[ManagedTable]:
    out: list[ManagedTable] = []
    for t in tables:
        if not t.is_active:
            continue
        if t.stage == "SOURCE_TO_SILVER":
            out += [ManagedTable(layer, t.table_name, t.stage) for layer in SOURCE_LAYERS]
        else:
            out.append(ManagedTable("gold", t.table_name, t.stage))
    return out


def maintenance_statements(catalog: str, table: ManagedTable, *, vacuum: bool = True,
                           retain_hours: int = MIN_VACUUM_RETAIN_HOURS) -> list[str]:
    if retain_hours < MIN_VACUUM_RETAIN_HOURS:
        raise ValueError(f"VACUUM retention must be at least {MIN_VACUUM_RETAIN_HOURS} hours "
                         f"to keep time travel and concurrent readers safe (got {retain_hours})")
    fqn = table.fqn(catalog)
    stmts = [f"OPTIMIZE {fqn}", f"ANALYZE TABLE {fqn} COMPUTE STATISTICS FOR ALL COLUMNS"]
    if vacuum:
        stmts.append(f"VACUUM {fqn} RETAIN {retain_hours} HOURS")
    return stmts


def _key_list(keys: list[str]) -> str:
    return ", ".join(keys)


def _null_keys_predicate(keys: list[str]) -> str:
    return " OR ".join(f"{k} IS NULL" for k in keys)


def integrity_checks(catalog: str, tables: Iterable[TableLike]) -> list[IntegrityCheck]:
    checks: list[IntegrityCheck] = []
    for t in tables:
        if not t.is_active or not t.merge_keys:
            continue
        layer = "silver" if t.stage == "SOURCE_TO_SILVER" else "gold"
        fqn = f"{catalog}.{layer}.{t.table_name}"
        keys = _key_list(t.merge_keys)
        current = " WHERE is_current" if t.load_type == "SCD2" else ""

        checks.append(IntegrityCheck(layer, t.table_name, "null_business_key", "error",
                                     f"SELECT count(*) AS violations FROM {fqn} "
                                     f"WHERE {_null_keys_predicate(t.merge_keys)}"))
        checks.append(IntegrityCheck(layer, t.table_name,
                                     "duplicate_current_key" if t.load_type == "SCD2" else "duplicate_business_key",
                                     "error",
                                     f"SELECT count(*) AS violations FROM (SELECT {keys} FROM {fqn}{current} "
                                     f"GROUP BY {keys} HAVING count(*) > 1)"))
        if t.load_type == "SCD2":
            checks.append(IntegrityCheck(layer, t.table_name, "key_without_current_version", "error",
                                         f"SELECT count(*) AS violations FROM (SELECT {keys} FROM {fqn} "
                                         f"GROUP BY {keys} HAVING max(CASE WHEN is_current THEN 1 ELSE 0 END) = 0)"))
            checks.append(IntegrityCheck(layer, t.table_name, "invalid_validity_interval", "error",
                                         f"SELECT count(*) AS violations FROM {fqn} "
                                         f"WHERE effective_to IS NOT NULL AND effective_to <= effective_from"))
            checks.append(IntegrityCheck(layer, t.table_name, "closed_version_marked_current", "error",
                                         f"SELECT count(*) AS violations FROM {fqn} "
                                         f"WHERE is_current AND effective_to IS NOT NULL"))
            checks.append(IntegrityCheck(layer, t.table_name, "overlapping_versions", "error",
                                         f"SELECT count(*) AS violations FROM (SELECT effective_from, effective_to, "
                                         f"lead(effective_from) OVER (PARTITION BY {keys} ORDER BY effective_from) "
                                         f"AS next_from FROM {fqn}) WHERE next_from IS NOT NULL "
                                         f"AND (effective_to IS NULL OR effective_to > next_from)"))
    return checks


def evaluate_freshness(layer: str, table: str, last_write: dt.datetime | None, now: dt.datetime,
                       sla_hours: float, warn_ratio: float = 0.8) -> FreshnessResult:
    if last_write is None:
        return FreshnessResult(layer, table, None, None, sla_hours, "MISSING")
    age = (now - last_write).total_seconds() / 3600
    if age > sla_hours:
        status = "BREACHED"
    elif age > sla_hours * warn_ratio:
        status = "AT_RISK"
    else:
        status = "OK"
    return FreshnessResult(layer, table, last_write, round(age, 2), sla_hours, status)


def is_data_operation(operation: str) -> bool:
    op = (operation or "").upper()
    return any(marker in op for marker in DATA_OPERATION_MARKERS) and "VACUUM" not in op


def expected_masks(catalog: str, tables: Iterable[TableLike]) -> set[tuple[str, str, str]]:
    out: set[tuple[str, str, str]] = set()
    for t in tables:
        if not t.is_active:
            continue
        layer = "silver" if t.stage == "SOURCE_TO_SILVER" else "gold"
        for col in getattr(t, "pii_columns", []) or []:
            out.add((layer, t.table_name, col))
    return out


def mask_drift(expected: set[tuple[str, str, str]],
               actual: set[tuple[str, str, str]]) -> dict[str, list[tuple[str, str, str]]]:
    return {"missing": sorted(expected - actual), "unexpected": sorted(actual - expected)}


def privilege_violations(grants: Iterable[tuple[str, str, str]], analyst_group: str) -> list[tuple[str, str, str]]:
    return sorted((grantee, schema, privilege) for grantee, schema, privilege in grants
                  if grantee == analyst_group and schema in RESTRICTED_SCHEMAS)


def restore_statement(fqn: str, *, version: int | None = None, timestamp: str | None = None) -> str:
    if (version is None) == (timestamp is None):
        raise ValueError("Provide exactly one of version or timestamp")
    if version is not None:
        if version < 0:
            raise ValueError("version must be >= 0")
        return f"RESTORE TABLE {fqn} TO VERSION AS OF {int(version)}"
    dt.datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    return f"RESTORE TABLE {fqn} TO TIMESTAMP AS OF '{timestamp}'"
