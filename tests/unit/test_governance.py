import sqlglot

from caresync import governance as g
from caresync.config import TableConfig
from metadata import gold_contracts, load_tables


def test_bootstrap_and_grants_are_valid_databricks_sql():
    stmts = g.bootstrap_statements("cat", "abfss://landing@acct.dfs.core.windows.net/") + g.grant_statements("cat")
    for s in stmts:
        sqlglot.parse_one(s, read="databricks")
    assert any("EXTERNAL VOLUME" in s for s in stmts)
    assert not any("TO `caresync_analysts`" in s and ".silver" in s for s in stmts), "analysts must not see silver"


def test_masks_generated_for_every_declared_pii_column():
    tables = [t for t in load_tables() if t.pii_columns]
    assert {t.table_name for t in tables} == {"patients", "patient_360"}
    pii = [g.PiiTable("silver", "patients", {"first_name": "string", "date_of_birth": "date"})]
    stmts = g.mask_statements("cat", pii)
    assert stmts == [
        "ALTER TABLE cat.silver.patients ALTER COLUMN first_name SET MASK cat.governance.mask_string",
        "ALTER TABLE cat.silver.patients ALTER COLUMN date_of_birth SET MASK cat.governance.mask_date",
    ]


def test_gold_contracts_are_valid_run_contracts():
    contracts = gold_contracts("rebuild-1")
    assert [c["table_name"] for c in contracts] == ["patient_360", "hospital_daily_summary", "lab_test_trends"]
    for c in contracts:
        cfg = TableConfig.from_json(c)
        assert any(r.rule_type == "UNIQUE" for r in cfg.dq_rules)
