# Operations runbook

The run-report e-mail is sent after **every** run. Its subject is
`<ENV> | <SUCCESS|PARTIAL|FAILED> | CARESYNC | PL_MASTER`.

## Triage in three queries

```sql
EXEC ctrl.usp_get_run_summary @run_id = '<run id from the e-mail>';
SELECT * FROM ctrl.vw_table_latest_status WHERE status NOT IN ('SUCCESS','NO_DATA');
SELECT * FROM ctrl.dq_result WHERE adf_run_id = '<run id>' AND passed = 0;
```

## Playbook

| Symptom | Likely cause | Action |
|---|---|---|
| Table `FAILED`, error contains `DQ FAIL threshold breached` | partner sent a broken file (circuit breaker) | Inspect the file in `landing/<system>/<table>/run_id=…`. Move it out of the `source` container, ask the partner to re-send, and rerun `PL_MASTER`. The watermark did not move, so nothing is lost. |
| Table `FAILED`, error contains `new source column(s)` | source added a column; `allow_schema_evolution = false` | Review the change. If accepted, set `allow_schema_evolution: true` (or add it to `schema_hints`) in `metadata/tables.yml` → PR → deploy → rerun. |
| Gold tables `SKIPPED` | an upstream silver table failed in this run | Fix the upstream table and rerun. Gold still serves the last consistent version. |
| Gold `FAILED`, error contains `Gold contract violated` | gold SQL produced duplicate keys or out-of-range values | The previous gold version is untouched (write-audit-publish). Fix the SQL, then run the `caresync_rebuild_gold` bundle job. |
| `rows_quarantined` spiking | partner data quality is degrading | `SELECT * FROM ctrl.vw_dq_trend WHERE table_name = '<t>'`. Share the `quarantine.<t>` rows with the partner. |
| Table stuck `IN_PROGRESS` | run cancelled or timed out | `usp_end_pipeline_run` marks it `FAILED` at the end of the master run. Rerunning is safe. |
| Need to reload a table from scratch | backfill or corruption | `UPDATE ctrl.watermark SET watermark_value = '1900-01-01T00:00:00' WHERE table_id = <id>;` then rerun. MERGE/SCD2 are hash-checked, so the reload is safe. |

## Reruns are safe

- Rerunning the **same ADF run** (retry from failure): bronze uses `replaceWhere` on `_batch_id`, so nothing is duplicated.
- Running **a new run** after a failure: the watermark was not advanced, so the same window is re-read.
- **Replaying already-loaded data**: MERGE updates only rows whose `_row_hash` changed. SCD2 creates no new version for unchanged rows.

## Platform operations jobs

| Signal | Where to look | Action |
|---|---|---|
| `caresync_data_integrity` failed | `SELECT * FROM <catalog>.ops.integrity_results WHERE status = 'FAIL' ORDER BY run_ts DESC` | Each row carries the exact SQL of the failing check. Run it to see the offending keys, fix the upstream cause, then reload the table (reset its watermark) or restore it. |
| `caresync_freshness_monitor` failed | `SELECT * FROM <catalog>.ops.freshness_results WHERE status <> 'OK' ORDER BY checked_at DESC` | Check the latest `PL_MASTER` run report. A breached Gold table usually means an upstream Silver table failed and Gold was skipped. |
| `caresync_governance_audit` failed | `SELECT * FROM <catalog>.ops.governance_audit ORDER BY run_ts DESC` | Missing mask: run `caresync_platform_setup`. Analyst privilege below Gold: revoke it and find who granted it in the Unity Catalog audit log. |
| Bad data published to a table | `DESCRIBE HISTORY <table>` | Run `caresync_restore_table` with `dry_run=true` and the target `version` or `timestamp`. Review the row-count impact, then rerun with `dry_run=false`. Every restore is recorded in `ops.restore_log`, and the pre-restore version remains available. |
