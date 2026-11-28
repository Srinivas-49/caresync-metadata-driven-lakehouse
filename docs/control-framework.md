# Control framework (`ctrl` schema)

Scripts in `sql/control/`, run in order. All of them are idempotent and are re-run on every deployment.

| File | Contents |
|---|---|
| `01_tables.sql` | `table_config`, `watermark`, `dq_rule`, `pipeline_run`, `audit_log`, `dq_result` with PK/FK/CHECK/UNIQUE constraints |
| `02_procedures.sql` | the six procedures ADF calls (below) |
| `03_views.sql` | `vw_table_latest_status`, `vw_pipeline_run_history`, `vw_dq_trend` |
| `04_seed_metadata.sql` | **generated** from `metadata/*.yml` by `tools/generate_seed.py`: MERGE upsert; removed tables are deactivated, not deleted |
| `99_drop_all.sql` | dev-only teardown |

## Tables

- **table_config**: one row per table per stage. Natural key `(table_name, stage)`.
  Constraints enforce the rules: `MERGE`/`SCD2` need `merge_keys`, a `COLUMN` watermark needs
  `watermark_column`, and `schema_hints` must be valid JSON.
- **watermark**: last successfully processed position per table. It moves forward only.
- **dq_rule**: rule type, column(s), JSON params, action and threshold.
- **pipeline_run**: one row per `PL_MASTER` run: `RUNNING → SUCCESS | PARTIAL | FAILED`.
- **audit_log**: one row per run, table and stage (unique), so ADF retries update the same row
  and increment `attempt`. Stores rows read/inserted/updated/written/quarantined, the watermark
  window, the full notebook result JSON and the error message.
- **dq_result**: every rule outcome for every run (for trend analysis).

## Procedures (the ADF ↔ control-DB API)

| Procedure | Called by | Does |
|---|---|---|
| `usp_start_pipeline_run` | PL_MASTER | creates the run row; its `start_time` becomes the run's `window_end` |
| `usp_get_tables_to_run` | stage fan-out | active tables by `load_priority`; for gold, marks tables with a failed upstream as `SKIPPED` |
| `usp_start_table_run` | per table | marks `IN_PROGRESS`, returns the extract query, landing folder, watermark window and the **`config_json` run contract** |
| `usp_end_table_run` | per table (success and failure paths) | parses the notebook result with `OPENJSON`, writes metrics and `dq_result`, advances the watermark only on success and only forwards |
| `usp_end_pipeline_run` | PL_MASTER | sweeps orphaned `IN_PROGRESS` rows to `FAILED`, computes the overall status |
| `usp_get_run_summary` | PL_SEND_EMAIL | per-table report for the e-mail |

## Run contract (`config_json`)

```json
{
  "table_id": 4, "table_name": "lab_results", "stage": "SOURCE_TO_SILVER",
  "source_system": "adls_csv", "source_object": "lab_results", "source_file_format": "csv",
  "load_type": "MERGE", "watermark_type": "FILE_MODIFIED", "watermark_column": null,
  "merge_keys": "lab_result_id", "dedupe_order_by": "reported_at",
  "schema_hints": {"lab_result_id": "bigint", "test_date": "date", "result_value": "decimal(10,2)", "...": "..."},
  "allow_schema_evolution": true, "cluster_by": "test_date",
  "watermark_from": "2026-11-27T05:00:01.123Z", "window_end": "2026-11-28T05:00:00.456Z",
  "run_id": "<adf run id>", "landing_folder": "adls_csv/lab_results/run_date=2026-11-28/run_id=<adf run id>",
  "dq_rules": [{"rule_name": "result_status_valid", "rule_type": "ACCEPTED_VALUES", "column_name": "result_status",
                "rule_params": {"values": ["Normal", "Abnormal", "Critical"]}, "action": "QUARANTINE", "threshold_pct": 0}]
}
```

## Notebook result (exit value → `usp_end_table_run`)

```json
{"status": "SUCCESS", "rows_read": 11, "rows_inserted": 4, "rows_updated": 1, "rows_written": 5,
 "rows_quarantined": 5, "duplicates_dropped": 1, "new_watermark": "2026-11-28T05:00:00.456",
 "dq_results": [{"rule_name": "type_cast", "action": "QUARANTINE", "total_count": 11, "failed_count": 1,
                 "failed_pct": 9.09, "passed": false}],
 "schema_changes": [], "duration_seconds": 14.2}
```

## Useful queries

```sql
-- Is everything fresh?
SELECT * FROM ctrl.vw_table_latest_status ORDER BY stage, table_name;

-- What happened in a run?
EXEC ctrl.usp_get_run_summary @run_id = '<run id>';

-- Is a partner feed getting worse?
SELECT * FROM ctrl.vw_dq_trend WHERE table_name = 'lab_results' ORDER BY run_date DESC;
```
