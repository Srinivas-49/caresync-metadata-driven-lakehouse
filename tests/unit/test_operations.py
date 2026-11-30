import datetime as dt

import pytest
import sqlglot

from caresync import operations as ops
from metadata import load_tables

SCD2_SCHEMA = "patient_id INT, effective_from TIMESTAMP, effective_to TIMESTAMP, is_current BOOLEAN"


def _by_name(name):
    return next(t for t in load_tables() if t.table_name == name)


def test_managed_tables_cover_every_layer_of_every_active_table():
    tables = load_tables()
    managed = ops.managed_tables(tables)
    sources = [t for t in tables if t.stage == "SOURCE_TO_SILVER" and t.is_active]
    golds = [t for t in tables if t.stage != "SOURCE_TO_SILVER" and t.is_active]
    assert len(managed) == 3 * len(sources) + len(golds)
    assert ops.ManagedTable("quarantine", "lab_results", "SOURCE_TO_SILVER") in managed
    assert ops.ManagedTable("gold", "patient_360", "SILVER_TO_GOLD").fqn("cat") == "cat.gold.patient_360"


def test_maintenance_statements_are_valid_and_enforce_safe_retention():
    t = ops.ManagedTable("silver", "lab_results", "SOURCE_TO_SILVER")
    stmts = ops.maintenance_statements("cat", t)
    assert stmts == [
        "OPTIMIZE cat.silver.lab_results",
        "ANALYZE TABLE cat.silver.lab_results COMPUTE STATISTICS FOR ALL COLUMNS",
        "VACUUM cat.silver.lab_results RETAIN 168 HOURS",
    ]
    for s in stmts[:2]:
        sqlglot.parse_one(s, read="databricks")
    assert len(ops.maintenance_statements("cat", t, vacuum=False)) == 2
    with pytest.raises(ValueError):
        ops.maintenance_statements("cat", t, retain_hours=24)


def test_integrity_checks_are_derived_from_load_type():
    checks = ops.integrity_checks("cat", load_tables())
    by_table = {}
    for c in checks:
        by_table.setdefault(c.table, set()).add(c.check)
    assert by_table["patients"] == {"null_business_key", "duplicate_current_key", "key_without_current_version",
                                    "invalid_validity_interval", "closed_version_marked_current",
                                    "overlapping_versions"}
    assert by_table["lab_results"] == {"null_business_key", "duplicate_business_key"}
    assert by_table["patient_360"] == {"null_business_key", "duplicate_business_key"}
    for c in checks:
        sqlglot.parse_one(c.sql, read="databricks")


def _run(spark, check, view):
    sql = check.sql.replace(f"c.{check.layer}.{check.table}", view)
    return spark.sql(sql).collect()[0]["violations"]


def test_scd2_integrity_sql_detects_each_violation_on_spark(spark):
    ts = dt.datetime
    rows = [
        (1, ts(2026, 1, 1), ts(2026, 2, 1), False),
        (1, ts(2026, 2, 1), None, True),
        (2, ts(2026, 1, 1), None, True),
        (2, ts(2026, 3, 1), None, True),
        (3, ts(2026, 1, 1), ts(2026, 2, 1), False),
        (4, ts(2026, 5, 1), ts(2026, 4, 1), False),
        (4, ts(2026, 6, 1), ts(2026, 7, 1), True),
        (5, ts(2026, 1, 1), ts(2026, 3, 1), False),
        (5, ts(2026, 2, 1), None, True),
        (None, ts(2026, 1, 1), None, True),
    ]
    spark.createDataFrame(rows, SCD2_SCHEMA).createOrReplaceTempView("patients_v")
    checks = {c.check: c for c in ops.integrity_checks("c", [_by_name("patients")])}
    got = {name: _run(spark, c, "patients_v") for name, c in checks.items()}
    assert got == {
        "null_business_key": 1,
        "duplicate_current_key": 1,
        "key_without_current_version": 1,
        "invalid_validity_interval": 1,
        "closed_version_marked_current": 1,
        "overlapping_versions": 2,
    }


def test_integrity_sql_reports_zero_on_clean_scd2_history(spark):
    ts = dt.datetime
    rows = [(1, ts(2026, 1, 1), ts(2026, 2, 1), False), (1, ts(2026, 2, 1), None, True),
            (2, ts(2026, 1, 1), None, True)]
    spark.createDataFrame(rows, SCD2_SCHEMA).createOrReplaceTempView("patients_clean_v")
    for c in ops.integrity_checks("c", [_by_name("patients")]):
        assert _run(spark, c, "patients_clean_v") == 0, c.check


def test_freshness_classification():
    now = dt.datetime(2026, 11, 30, 12, 0)
    assert ops.evaluate_freshness("silver", "t", now - dt.timedelta(hours=2), now, 26).status == "OK"
    assert ops.evaluate_freshness("silver", "t", now - dt.timedelta(hours=22), now, 26).status == "AT_RISK"
    breached = ops.evaluate_freshness("silver", "t", now - dt.timedelta(hours=30), now, 26)
    assert breached.status == "BREACHED" and breached.age_hours == 30.0
    assert ops.evaluate_freshness("gold", "t", None, now, 26).status == "MISSING"


def test_mask_drift_against_metadata():
    expected = ops.expected_masks("cat", load_tables())
    assert ("silver", "patients", "date_of_birth") in expected
    assert ("gold", "patient_360", "first_name") in expected
    actual = set(expected) - {("gold", "patient_360", "last_name")} | {("silver", "doctors", "doctor_name")}
    drift = ops.mask_drift(expected, actual)
    assert drift == {"missing": [("gold", "patient_360", "last_name")],
                     "unexpected": [("silver", "doctors", "doctor_name")]}


def test_restore_statement_requires_exactly_one_target():
    assert ops.restore_statement("c.silver.t", version=12) == "RESTORE TABLE c.silver.t TO VERSION AS OF 12"
    assert ops.restore_statement("c.silver.t", timestamp="2026-11-30T05:00:00Z") == \
        "RESTORE TABLE c.silver.t TO TIMESTAMP AS OF '2026-11-30T05:00:00Z'"
    for bad in ({}, {"version": 1, "timestamp": "2026-11-30"}, {"version": -1}, {"timestamp": "not-a-date"}):
        with pytest.raises(ValueError):
            ops.restore_statement("c.silver.t", **bad)


def test_only_data_changing_commits_count_for_freshness():
    for op in ("WRITE", "MERGE", "CREATE OR REPLACE TABLE AS SELECT", "STREAMING UPDATE", "DELETE", "RESTORE"):
        assert ops.is_data_operation(op), op
    for op in ("OPTIMIZE", "VACUUM START", "VACUUM END", "SET TBLPROPERTIES", "ADD CONSTRAINT", ""):
        assert not ops.is_data_operation(op), op


def test_analysts_must_not_hold_privileges_below_gold():
    grants = [("caresync_analysts", "gold", "SELECT"), ("caresync_analysts", "silver", "SELECT"),
              ("caresync_engineers", "silver", "ALL PRIVILEGES"), ("caresync_analysts", "bronze", "USE SCHEMA")]
    assert ops.privilege_violations(grants, "caresync_analysts") == [
        ("caresync_analysts", "bronze", "USE SCHEMA"), ("caresync_analysts", "silver", "SELECT")]
