"""End-to-end: Postgres + partner files -> bronze -> silver -> gold, through
the same control-flow as ADF PL_MASTER, using the production Databricks code.

Runs (shared fixture, executed once):
  1 initial  2 incremental  3 incremental + messy partner file  4 no changes
  5 partner sends a mostly-broken file  -> circuit breaker, gold skipped
  6 broken file removed, fixed file sent -> recovers, watermark catches up
  7 ADF retry of run 6 with the same run_id -> nothing duplicated
"""

from __future__ import annotations

import pathlib

import pytest
from pyspark.sql import functions as F

pytestmark = pytest.mark.integration

ROOT = pathlib.Path(__file__).resolve().parents[2]


def by_table(report, stage="SOURCE_TO_SILVER"):
    return {s["table_name"]: s for s in report.summary if s["stage"] == stage}


@pytest.fixture(scope="module")
def world(tmp_path_factory, spark):
    from harness import LocalOrchestrator
    from run_e2e import scenario

    work = tmp_path_factory.mktemp("e2e")
    orc = LocalOrchestrator(work, spark=spark)
    orc.bootstrap()
    snap = {}
    reports = scenario(orc, verbose=False)
    snap["after_run4"] = {
        "patients": orc.table("silver", "patients").count(),
        "lab_results": orc.table("silver", "lab_results").count(),
        "lab_wm": orc.ctrl.watermark("lab_results"),
    }

    # ---- run 5: broken partner file (most rows have no result_status)
    header = ("lab_result_id,patient_id,hospital_id,doctor_id,test_name,test_date,"
              "result_value,result_unit,result_status,reported_at\n")
    broken = work / "lab_results_broken.csv"
    broken.write_text(header + "".join(
        f"{9000 + i},1,1,1,HbA1c,2026-09-20,6.0,%,{'Normal' if i < 2 else ''},2026-09-21T08:00:00\n"
        for i in range(10)))
    dropped = orc.drop_file(broken, "lab_results")
    reports.append(orc.run_master())
    snap["after_run5_lab_wm"] = orc.ctrl.watermark("lab_results")

    # ---- run 6: ops moves the bad file away, partner re-sends a fixed one (with a new column)
    dropped.unlink()
    fixed = work / "lab_results_fixed.csv"
    fixed.write_text(header.strip() + ",lab_vendor\n" + "".join(
        f"{9000 + i},1,1,1,HbA1c,2026-09-20,6.0,%,Normal,2026-09-21T08:00:00,QuestLabs\n" for i in range(10)))
    orc.drop_file(fixed, "lab_results")
    reports.append(orc.run_master())

    # ---- run 7: ADF retries run 6 with the same run id
    reports.append(orc.run_master(run_id=reports[-1].run_id))

    yield orc, reports, snap
    orc.close()


def test_runs_1_to_4_succeed(world):
    _, reports, _ = world
    assert [r.status for r in reports[:4]] == ["SUCCESS"] * 4


def test_initial_load_counts(world):
    _, reports, _ = world
    s = by_table(reports[0])
    assert s["hospitals"]["rows_inserted"] == 50
    assert s["doctors"]["rows_inserted"] == 500
    assert s["patients"]["rows_inserted"] == 5000
    assert s["lab_results"]["rows_inserted"] == 8228
    assert s["insurance_providers"]["rows_inserted"] == 25


def test_incremental_merge_touches_only_changes(world):
    _, reports, _ = world
    s = by_table(reports[1])
    assert (s["hospitals"]["rows_inserted"], s["hospitals"]["rows_updated"]) == (1, 1)
    assert (s["doctors"]["rows_inserted"], s["doctors"]["rows_updated"]) == (2, 1)
    assert s["insurance_providers"]["rows_inserted"] == 30        # FULL snapshot replace
    assert s["lab_results"]["rows_inserted"] == 20


def test_patients_scd2_history(world):
    orc, _, _ = world
    p = orc.table("silver", "patients")
    assert p.where("is_current").groupBy("patient_id").count().where("count > 1").count() == 0
    history = p.where("patient_id IN (1, 2500, 2, 3500)").groupBy("patient_id").count().collect()
    assert all(r["count"] == 2 for r in history)                 # each updated once -> 2 versions
    expired = p.where("NOT is_current").collect()
    assert all(r["effective_to"] is not None for r in expired)


def test_messy_feed_is_deduped_corrected_and_quarantined(world):
    orc, reports, _ = world
    s = by_table(reports[2])["lab_results"]
    assert s["rows_read"] == 11
    assert s["rows_quarantined"] == 5
    assert s["rows_updated"] == 1                                 # 8240 corrected in place
    labs = orc.table("silver", "lab_results")
    assert labs.where("lab_result_id = 8240").count() == 1
    assert float(labs.where("lab_result_id = 8240").first()["result_value"]) == 181.5
    assert float(labs.where("lab_result_id = 8250").first()["result_value"]) == 4.2   # latest wins
    assert float(labs.where("lab_result_id = 8257").first()["result_value"]) == 7.4   # trimmed
    q = {r["_raw"]: r["_dq_failures"] for r in orc.table("quarantine", "lab_results").collect()}
    reasons = sorted(x for v in q.values() for x in v)
    assert reasons == sorted(["patient_id_not_null", "result_status_valid", "type_cast:result_value",
                              "test_date_not_in_future", "result_value_non_negative"])


def test_warn_rule_counts_but_loads(world):
    orc, reports, _ = world
    rows = orc.ctrl.q("SELECT failed_count FROM dq_result WHERE adf_run_id=? AND rule_name='reported_after_test'",
                      reports[2].run_id)
    assert rows[0]["failed_count"] >= 1
    assert orc.table("silver", "lab_results").where("lab_result_id = 8255").count() == 1


def test_no_change_run_is_idempotent(world):
    _, reports, snap = world
    s = by_table(reports[3])
    assert all((x["rows_inserted"] or 0) == 0 and (x["rows_updated"] or 0) == 0 for x in s.values())
    assert s["lab_results"]["status"] == "NO_DATA"
    assert s["insurance_providers"]["status"] == "NO_DATA"


def test_gold_tables_respect_their_grain(world):
    orc, _, _ = world
    p360 = orc.table("gold", "patient_360")
    assert p360.count() == p360.select("patient_id").distinct().count()
    assert p360.count() == orc.table("silver", "patients").where("is_current").count()
    hds = orc.table("gold", "hospital_daily_summary")
    assert hds.groupBy("hospital_id", "summary_date").count().where("count > 1").count() == 0
    assert hds.where("abnormal_rate_pct < 0 OR abnormal_rate_pct > 100").count() == 0


def test_circuit_breaker_fails_table_and_skips_dependent_gold(world):
    orc, reports, snap = world
    run5 = reports[4]
    assert run5.status == "PARTIAL"
    s = by_table(run5)
    assert s["lab_results"]["status"] == "FAILED"
    assert "batch_mostly_valid" in s["lab_results"]["error_message"]
    gold = by_table(run5, "SILVER_TO_GOLD")
    assert {g["status"] for g in gold.values()} == {"SKIPPED"}    # all gold depends on lab_results
    assert snap["after_run5_lab_wm"] == snap["after_run4"]["lab_wm"]   # watermark held
    assert s["patients"]["status"] == "SUCCESS"                   # other tables unaffected


def test_recovery_and_schema_evolution(world):
    orc, reports, _ = world
    run6 = reports[5]
    assert run6.status == "SUCCESS"
    s = by_table(run6)["lab_results"]
    assert s["rows_inserted"] == 10
    labs = orc.table("silver", "lab_results")
    assert "lab_vendor" in labs.columns                           # approved evolution
    assert labs.where("lab_vendor = 'QuestLabs'").count() == 10
    assert labs.where("lab_result_id < 9000 AND lab_vendor IS NOT NULL").count() == 0


def test_adf_retry_with_same_run_id_duplicates_nothing(world):
    orc, reports, _ = world
    run6, run7 = reports[5], reports[6]
    assert run7.run_id == run6.run_id and run7.status == "SUCCESS"
    bronze = orc.table("bronze", "lab_results").where(F.col("_batch_id") == run6.run_id)
    assert bronze.count() == 10                                   # replaceWhere, not appended twice
    assert orc.table("silver", "lab_results").where("lab_result_id >= 9000").count() == 10
    attempts = orc.ctrl.q("SELECT attempt FROM audit_log WHERE adf_run_id=? AND stage='SOURCE_TO_SILVER'",
                          run6.run_id)
    assert {a["attempt"] for a in attempts} == {2}


def test_watermarks_only_move_forward(world):
    orc, reports, _ = world
    from harness import parse_ts
    for table in ("hospitals", "doctors", "patients", "lab_results"):
        rows = orc.ctrl.q(
            "SELECT a.watermark_from, a.watermark_to FROM audit_log a JOIN table_config c USING (table_id) "
            "WHERE c.table_name=? AND a.stage='SOURCE_TO_SILVER' AND a.watermark_to IS NOT NULL", table)
        for r in rows:
            assert parse_ts(r["watermark_to"]) >= parse_ts(r["watermark_from"])


def test_run_report_written_for_every_run(world):
    _, reports, _ = world
    for r in reports:
        html = r.email_html.read_text()
        assert r.status in html and "lab_results" in html
