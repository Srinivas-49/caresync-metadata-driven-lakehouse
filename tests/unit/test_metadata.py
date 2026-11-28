import pathlib
import re
import subprocess
import sys

import pytest

from metadata import MetadataError, TableMeta, load_rules, load_tables, validate_tables

ROOT = pathlib.Path(__file__).resolve().parents[2]


def test_metadata_loads_and_validates():
    tables = load_tables()
    rules = load_rules(tables)
    assert {t.table_name for t in tables if t.stage == "SOURCE_TO_SILVER"} == {
        "hospitals", "doctors", "patients", "lab_results", "insurance_providers"}
    assert len(rules) >= 15


def test_generated_seed_sql_is_in_sync():
    res = subprocess.run([sys.executable, str(ROOT / "tools" / "generate_seed.py"), "--check"],
                         capture_output=True, text=True)
    assert res.returncode == 0, res.stdout


def test_every_gold_table_has_sql_and_a_pk_contract():
    tables = load_tables()
    rules = load_rules(tables)
    for t in (t for t in tables if t.stage == "SILVER_TO_GOLD"):
        sql = (ROOT / "databricks" / "sql" / "gold" / f"{t.table_name}.sql").read_text()
        refs = set(re.findall(r"\$\{silver\.(\w+)\}", sql))
        assert refs <= set(t.depends_on) | {"calendar"}, f"{t.table_name} reads undeclared tables"
        assert set(t.depends_on) - {"calendar"} <= refs, f"{t.table_name} declares unused deps"
        assert any(r.table_name == t.table_name and r.rule_type == "UNIQUE" for r in rules)


def test_dq_rules_on_csv_tables_reference_declared_columns():
    tables = {t.table_name: t for t in load_tables()}
    for r in load_rules(list(tables.values())):
        t = tables[r.table_name]
        if t.schema_hints and r.column_name:
            for c in r.column_name.split(","):
                assert c.strip() in t.schema_hints, f"{r.rule_name}: {c} not in {t.table_name} schema"


@pytest.mark.parametrize("bad, msg", [
    (dict(load_type="SCD2", merge_keys=["id"]), "scd2_effective_column"),
    (dict(load_type="MERGE"), "merge_keys"),
    (dict(source_system="adls_csv", load_type="FULL"), "schema_hints"),
])
def test_validation_rejects_bad_metadata(bad, msg):
    t = TableMeta(table_id=1, table_name="x", stage="SOURCE_TO_SILVER", **{"load_type": "FULL", **bad})
    with pytest.raises(MetadataError, match=msg):
        validate_tables([t])
