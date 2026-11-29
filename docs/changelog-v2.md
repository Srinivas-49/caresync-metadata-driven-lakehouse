# v2: what changed from v1

v1 lived in two repos (`ADB-CareSync-Repo`, `E2E_Azure_Data-Engineering-_Care_Sync_Project`)
plus local SQL scripts. v2 merges them into one repo and fixes the issues below.

## Bugs fixed

| # | v1 issue | Impact | v2 fix |
|---|---|---|---|
| 1 | Trigger `TGR_CARESYNC_DAILY` was `frequency: Month, interval: 3, monthDays: [31]` | "daily" job ran only on the 31st, every third month, and skipped months without a 31st | `Day / 1` at 05:00 `GMT Standard Time` |
| 2 | Watermark set to `SYSUTCDATETIME()` *after* the load | rows/files arriving during the run were skipped forever | column watermark = `MAX(watermark_column)` of the batch; file watermark = run's `window_end`; both monotonic |
| 3 | Gold failure status written as `'FALIED'` | violated the `CHECK` constraint, so the failure was never recorded | stored procedures with fixed status values |
| 4 | E-mail subject used `variables('body_subject')` but the value was set in `subject` | every e-mail had an empty subject | subject built directly from env + run status |
| 5 | `Send Email` ran only if gold *succeeded* | **no e-mail when the run failed** | runs on `Completed`; master then fails explicitly if the status isn't SUCCESS |
| 6 | `lab_results` was APPEND with no dedupe | partner re-sends created duplicate results | MERGE on `lab_result_id`, latest `reported_at` wins |
| 7 | MERGE path had no in-batch dedupe | MERGE fails on duplicate source keys | `dedupe_latest()` before every keyed load |
| 8 | `start_time` formatted with `hh` (12-hour) | 08:00 and 20:00 batches collided in the same landing folder | landing folder keyed by `run_date` + ADF `run_id` |
| 9 | CSV read with `inferSchema=true` | types changed between files; bad values failed whole loads | bronze keeps strings; silver casts via `schema_hints` with `try_cast`; failures quarantined |
| 10 | Audit updated by `(run_id, table_id)` only | gold and silver rows could overwrite each other | unique `(run_id, table_id, stage)` + `attempt` counter |
| 11 | Pipelines built SQL by string concatenation | injection-prone, logic scattered across pipelines | all control-DB access through parameterised `ctrl.usp_*` procedures |

## Security fixes

- **Logic App URL with its `sig=` SAS key was committed** in `factory/*.json`. It's now read from
  Key Vault at run time (and the key should be rotated).
- Personal e-mail address removed from global parameters.
- Databricks PAT → managed identity. All-purpose `existingClusterId` → ephemeral job cluster under a policy.
- Azure SQL user/password → managed identity. ADLS `encryptedCredential` → managed identity.

## Upgrades

Metadata-as-code with CI drift check · JSON run contract · SCD2 patients · hash-based change
detection · DQ engine with quarantine/warn/fail · schema contracts and evolution · dependency-aware
gold · write-audit-publish gold · PII column masks from metadata · Asset Bundles · GitHub Actions
CI/CD with OIDC · 62 unit tests + 7-run integration scenario · runbook and ADRs.
