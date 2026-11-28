"""Metadata-driven data quality engine.

Row-level rules (NOT_NULL, ACCEPTED_VALUES, RANGE, REGEX, EXPRESSION) become
boolean "failed" expressions evaluated in a single pass. Table-level rules
(UNIQUE, ROW_COUNT_MIN) are evaluated on the whole frame — used as
contracts on gold tables before they are published (write-audit-publish).

Actions: QUARANTINE (row diverted), WARN (row loads, counted),
FAIL (whole load fails if failing % > threshold_pct).
"""

from __future__ import annotations

from dataclasses import asdict, dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from .config import DQRule
from .transforms import CAST_FAILURES

ROW_RULES = {"NOT_NULL", "ACCEPTED_VALUES", "RANGE", "REGEX", "EXPRESSION"}
TABLE_RULES = {"UNIQUE", "ROW_COUNT_MIN"}
QUARANTINE_REASONS = "_dq_failures"


class DataQualityError(RuntimeError):
    def __init__(self, message: str, results: list[dict]):
        super().__init__(message)
        self.results = results


@dataclass
class RuleResult:
    rule_name: str
    rule_type: str
    action: str
    total_count: int
    failed_count: int
    failed_pct: float
    threshold_pct: float
    passed: bool

    def as_dict(self) -> dict:
        return asdict(self)


def _lit_list(values) -> str:
    out = []
    for v in values:
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            out.append(str(v))
        else:
            out.append("'" + str(v).replace("'", "\\'") + "'")
    return ", ".join(out)


def failed_condition(rule: DQRule) -> Column:
    """Expression that is TRUE when a row FAILS the rule."""
    p = rule.params or {}
    col = f"`{rule.column_name}`" if rule.column_name else None
    t = rule.rule_type
    if t == "NOT_NULL":
        expr = f"{col} IS NULL"
    elif t == "ACCEPTED_VALUES":
        expr = f"{col} IS NOT NULL AND {col} NOT IN ({_lit_list(p['values'])})"
    elif t == "RANGE":
        bounds = []
        if p.get("min") is not None:
            bounds.append(f"{col} < {p['min']}")
        if p.get("max") is not None:
            bounds.append(f"{col} > {p['max']}")
        if not bounds:
            raise ValueError(f"RANGE rule {rule.rule_name} needs min and/or max")
        expr = f"{col} IS NOT NULL AND ({' OR '.join(bounds)})"
    elif t == "REGEX":
        pattern = p["pattern"].replace("\\", "\\\\").replace("'", "\\'")
        expr = f"{col} IS NOT NULL AND NOT ({col} RLIKE '{pattern}')"
    elif t == "EXPRESSION":
        expr = f"NOT COALESCE(({p['expr']}), FALSE)"
    else:
        raise ValueError(f"{t} is not a row-level rule")
    return F.expr(expr)


def _pct(failed: int, total: int) -> float:
    return round(100.0 * failed / total, 2) if total else 0.0


def _result(rule: DQRule, total: int, failed: int) -> RuleResult:
    pct = _pct(failed, total)
    passed = pct <= rule.threshold_pct if rule.action == "FAIL" else failed == 0
    return RuleResult(rule.rule_name, rule.rule_type, rule.action, total, failed, pct, rule.threshold_pct, passed)


def evaluate_rows(df: DataFrame, rules: list[DQRule]) -> tuple[DataFrame, DataFrame, list[dict]]:
    """Split a batch into (valid, quarantined) and return per-rule results.

    Raises DataQualityError if any FAIL rule exceeds its threshold.
    """
    row_rules = [r for r in rules if r.rule_type in ROW_RULES]
    flags = {f"_f{i}": failed_condition(r) for i, r in enumerate(row_rules)}
    flagged = df
    for name, cond in flags.items():
        flagged = flagged.withColumn(name, F.coalesce(cond, F.lit(False)))

    has_cast = CAST_FAILURES in df.columns
    reasons = [F.when(F.col(f"_f{i}"), F.lit(r.rule_name)) for i, r in enumerate(row_rules) if r.action == "QUARANTINE"]
    cast_reasons = (F.transform(F.col(CAST_FAILURES), lambda c: F.concat(F.lit("type_cast:"), c))
                    if has_cast else F.array().cast("array<string>"))
    flagged = flagged.withColumn(
        QUARANTINE_REASONS,
        F.concat(F.filter(F.array(*reasons), lambda x: x.isNotNull()) if reasons else F.array().cast("array<string>"),
                 cast_reasons),
    )

    aggs = [F.count(F.lit(1)).alias("_total")]
    aggs += [F.sum(F.col(n).cast("long")).alias(n) for n in flags]
    if has_cast:
        aggs.append(F.sum((F.size(CAST_FAILURES) > 0).cast("long")).alias("_cast"))
    stats = flagged.agg(*aggs).first().asDict()
    total = int(stats["_total"] or 0)

    results: list[RuleResult] = [_result(r, total, int(stats[f"_f{i}"] or 0)) for i, r in enumerate(row_rules)]
    if has_cast:
        results.append(_result(DQRule("type_cast", "TYPE_CAST", "QUARANTINE"), total, int(stats["_cast"] or 0)))
    result_dicts = [r.as_dict() for r in results]

    breaches = [r for r in results if r.action == "FAIL" and not r.passed]
    if breaches:
        detail = "; ".join(f"{b.rule_name}: {b.failed_pct}% > {b.threshold_pct}%" for b in breaches)
        raise DataQualityError(f"DQ FAIL threshold breached — {detail}", result_dicts)

    drop = list(flags)
    valid = flagged.where(F.size(QUARANTINE_REASONS) == 0).drop(*drop, QUARANTINE_REASONS)
    quarantined = flagged.where(F.size(QUARANTINE_REASONS) > 0).drop(*drop)
    return valid, quarantined, result_dicts


def evaluate_table(df: DataFrame, rules: list[DQRule]) -> list[dict]:
    """Contract checks on a complete table (gold). Raises on FAIL breaches."""
    total = df.count()
    results: list[RuleResult] = []
    for rule in rules:
        if rule.rule_type == "UNIQUE":
            keys = rule.columns
            dupes = (df.groupBy(*keys).count().where("count > 1")
                       .agg(F.coalesce(F.sum("count"), F.lit(0)).alias("n")).first()["n"])
            results.append(_result(rule, total, int(dupes)))
        elif rule.rule_type == "ROW_COUNT_MIN":
            minimum = int((rule.params or {}).get("min", 1))
            failed = 0 if total >= minimum else 1
            r = _result(rule, 1, failed)
            r.total_count = total
            results.append(r)
        elif rule.rule_type in ROW_RULES:
            failed = df.where(failed_condition(rule)).count()
            results.append(_result(rule, total, failed))
    dicts = [r.as_dict() for r in results]
    breaches = [r for r in results if r.action == "FAIL" and not r.passed]
    if breaches:
        detail = "; ".join(f"{b.rule_name} ({b.failed_count} rows)" for b in breaches)
        raise DataQualityError(f"Gold contract violated — {detail}", dicts)
    return dicts
