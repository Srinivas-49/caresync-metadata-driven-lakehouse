"""Generate sql/control/04_seed_metadata.sql from /metadata/*.yml.

    python tools/generate_seed.py           # write the file
    python tools/generate_seed.py --check   # CI: fail if the file is stale

The generated script is an idempotent MERGE keyed on the natural key
(table_name, stage), so it can be re-run in every environment on every
deployment: new tables are inserted, changed ones updated, removed ones
deactivated (never deleted, so audit history keeps its foreign keys).
"""

from __future__ import annotations

import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from metadata import ROOT, load_rules, load_tables, table_for_rule  # noqa: E402

OUT = ROOT / "sql" / "control" / "04_seed_metadata.sql"


def q(value) -> str:
    """Render a Python value as a T-SQL literal."""
    if value is None or value == [] or value == {}:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, list):
        value = ",".join(value)
    if isinstance(value, dict):
        value = json.dumps(value, separators=(",", ":"))
    return "N'" + str(value).replace("'", "''") + "'"


def render() -> str:
    tables = load_tables()
    rules = load_rules(tables)

    cols = [
        "table_name", "stage", "source_system", "source_schema_name", "source_object",
        "source_file_format", "load_type", "watermark_type", "watermark_column", "merge_keys",
        "dedupe_order_by", "scd2_effective_column", "schema_hints", "allow_schema_evolution",
        "cluster_by", "pii_columns", "depends_on", "load_priority", "description", "is_active",
    ]
    rows = []
    for t in tables:
        rows.append("    (" + ", ".join(q(getattr(t, c)) for c in cols) + ")")

    rule_cols = ["table_name", "stage", "rule_name", "rule_type", "column_name", "rule_params",
                 "action", "threshold_pct", "is_active"]
    rule_rows = []
    for r in rules:
        t = table_for_rule(tables, r)
        vals = [t.table_name, t.stage, r.rule_name, r.rule_type, r.column_name, r.rule_params,
                r.action, r.threshold_pct, r.is_active]
        rule_rows.append("    (" + ", ".join(q(v) for v in vals) + ")")

    set_clause = ",\n        ".join(f"t.{c} = s.{c}" for c in cols if c not in ("table_name", "stage"))
    col_list = ", ".join(cols)
    src_list = ", ".join(f"s.{c}" for c in cols)

    rows_sql = ",\n".join(rows)
    rule_rows_sql = ",\n".join(rule_rows)
    return f"""/* =====================================================================
   GENERATED FILE — DO NOT EDIT.
   Source: metadata/tables.yml, metadata/dq_rules.yml
   Regenerate with: python tools/generate_seed.py
   Idempotent upsert of pipeline metadata ({len(tables)} tables, {len(rules)} DQ rules).
   ===================================================================== */
SET NOCOUNT ON;
SET XACT_ABORT ON;
BEGIN TRANSACTION;

MERGE ctrl.table_config AS t
USING (VALUES
{rows_sql}
) AS s ({col_list})
ON t.table_name = s.table_name AND t.stage = s.stage
WHEN MATCHED THEN UPDATE SET
        {set_clause},
        t.updated_timestamp = SYSUTCDATETIME()
WHEN NOT MATCHED BY TARGET THEN
    INSERT ({col_list})
    VALUES ({src_list})
WHEN NOT MATCHED BY SOURCE THEN
    UPDATE SET t.is_active = 0, t.updated_timestamp = SYSUTCDATETIME();

MERGE ctrl.dq_rule AS t
USING (
    SELECT c.table_id, v.rule_name, v.rule_type, v.column_name, v.rule_params,
           v.action, v.threshold_pct, v.is_active
    FROM (VALUES
{rule_rows_sql}
    ) AS v ({", ".join(rule_cols)})
    JOIN ctrl.table_config c ON c.table_name = v.table_name AND c.stage = v.stage
) AS s
ON t.table_id = s.table_id AND t.rule_name = s.rule_name
WHEN MATCHED THEN UPDATE SET
        t.rule_type = s.rule_type, t.column_name = s.column_name, t.rule_params = s.rule_params,
        t.action = s.action, t.threshold_pct = s.threshold_pct, t.is_active = s.is_active
WHEN NOT MATCHED BY TARGET THEN
    INSERT (table_id, rule_name, rule_type, column_name, rule_params, action, threshold_pct, is_active)
    VALUES (s.table_id, s.rule_name, s.rule_type, s.column_name, s.rule_params, s.action, s.threshold_pct, s.is_active)
WHEN NOT MATCHED BY SOURCE THEN
    UPDATE SET t.is_active = 0;

COMMIT TRANSACTION;
GO
"""


def main() -> int:
    content = render()
    if "--check" in sys.argv:
        if not OUT.exists() or OUT.read_text() != content:
            print(f"{OUT.relative_to(ROOT)} is out of date — run: python tools/generate_seed.py")
            return 1
        print("seed metadata is up to date")
        return 0
    OUT.write_text(content)
    print(f"wrote {OUT.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
