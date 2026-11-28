# Architecture and design

## Layers

| Layer | Where | Contents | Write pattern |
|---|---|---|---|
| Source | Neon PostgreSQL, ADLS `source` container | hospitals, doctors, patients; partner CSVs (lab results, insurers) | n/a |
| Landing | ADLS `landing` container → UC volume `<catalog>.landing.raw` | Files exactly as copied: `<system>/<table>/run_date=YYYY-MM-DD/run_id=<guid>/` | ADF Copy |
| Bronze | `<catalog>.bronze.<table>` | Every delivered record, all columns as delivered (CSV kept as STRING), plus `_batch_id`, `_source_file`, `_ingested_at` | append, `replaceWhere _batch_id` (idempotent) |
| Quarantine | `<catalog>.quarantine.<table>` | Rejected rows as raw JSON plus an array of failed rules | append, `replaceWhere _batch_id` |
| Silver | `<catalog>.silver.<table>` | Typed, trimmed, deduplicated, conformed; `_row_hash`, `_inserted_at`, `_updated_at`; SCD2 adds `effective_from/effective_to/is_current` | FULL / APPEND / MERGE / SCD2 |
| Gold | `<catalog>.gold.<table>` | Business aggregates at a declared grain | write-audit-publish overwrite |

## Separation of concerns

- **ADF orchestrates**: scheduling, fan-out, retries, copying data in, audit calls, alerting.
  It contains no business logic and no table names.
- **Azure SQL holds state**: what to load, how, the watermarks, and what happened.
  All access goes through `ctrl.usp_*` procedures, never ad-hoc SQL built from pipeline strings.
- **Databricks transforms**: one generic notebook per stage. The notebook never connects
  to the control DB. Everything it needs arrives in `config_json`, and everything it learned
  is returned as JSON. This keeps the Spark code testable offline (see ADR-001).

## Key design decisions

| Decision | Why |
|---|---|
| JSON run contract between orchestrator and compute | Decouples ADF from Spark. The same notebook runs from ADF, from a Databricks job, or from a pytest fixture. |
| Metadata in YAML, generated into T-SQL | Reviewable in PRs, validated in CI, one source of truth for the control DB, the local harness and the tests. |
| Hash-based change detection (`_row_hash`, SHA-256 over business columns, excluding the watermark column) | MERGE rewrites only rows that actually changed, a "touch" (`updated_at` only) doesn't create an SCD2 version, and replays are no-ops. |
| `>=` on column watermarks | Rows committed in the same microsecond as the last watermark are never lost. The overlap is harmless because silver loads are hash-checked. |
| One window end per run (`pipeline_run.start_time`) | File feeds use `[watermark, window_end)`: no gap and no double read, even when files land mid-run. |
| Lab results changed from APPEND to MERGE on `lab_result_id` | Partners re-send corrected results. APPEND would duplicate them. |
| Patients as SCD2 | Demographic history (address, insurer) is clinically and financially relevant. Gold reads `is_current`. |
| Quarantine instead of drop | Bad partner rows are kept with reasons, so they can be reported back to the partner and replayed. |
| Gold skipped when upstream failed | Consistency beats freshness for clinical reporting. Yesterday's consistent numbers are better than today's half-updated ones. |
| No `overwriteSchema` on gold | A gold schema change is a breaking change for dashboards and Genie, so it must be a deliberate migration. |
| Managed identity everywhere, secrets only in Key Vault | No credentials in Git or ADF JSON. The Logic App URL (it embeds a SAS signature) is fetched at run time. |
| Ephemeral job clusters under a cluster policy | No always-on all-purpose cluster. The policy pins the runtime and the Unity Catalog access mode. |

## Scaling considerations (what changes at 100x)

- **Bronze ingestion**: switch landing → bronze to Auto Loader (`cloudFiles`) with file
  notifications. The run contract and silver logic are unchanged.
- **Fan-out**: raise `batchCount`, or move the per-table loop into a single Databricks job
  with `for_each` tasks to amortise cluster start-up. ADF would then call one job per stage.
- **Gold**: switch the full rebuild to incremental MERGE driven by silver Change Data Feed
  (already enabled on silver tables by `DeltaSparkStore`).
- **Layout**: liquid clustering keys come from `cluster_by` in metadata. Predictive
  optimisation handles OPTIMIZE/VACUUM on UC managed tables.
- **Deletes from CDC sources**: add a `soft_delete_column` to the contract and a
  `whenMatchedDelete`/flag clause. FULL tables already capture hard deletes.
