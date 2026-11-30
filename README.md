<div align="center">

# CareSync

### Metadata-Driven Healthcare Lakehouse on Azure

One generic pipeline · every table defined as metadata · no table-specific code

[![CI](https://github.com/Srinivas-49/caresync-metadata-driven-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/Srinivas-49/caresync-metadata-driven-lakehouse/actions/workflows/ci.yml)
[![CD](https://github.com/Srinivas-49/caresync-metadata-driven-lakehouse/actions/workflows/cd.yml/badge.svg)](https://github.com/Srinivas-49/caresync-metadata-driven-lakehouse/actions/workflows/cd.yml)
![Tests](https://img.shields.io/badge/tests-85%20passing-2ea44f)
![Python](https://img.shields.io/badge/python-3.11-3776AB?logo=python&logoColor=white)
![License](https://img.shields.io/badge/license-MIT-blue)

![Azure Data Factory](https://img.shields.io/badge/Azure%20Data%20Factory-0078D4?logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4?logo=delta&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-1B3139?logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Azure SQL](https://img.shields.io/badge/Azure%20SQL-CC2927?logo=microsoftsqlserver&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?logo=postgresql&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/GitHub%20Actions-2088FF?logo=githubactions&logoColor=white)

</div>

<table>
<tr>
<td align="center"><b>5</b><br/><sub>source tables<br/>2 source systems</sub></td>
<td align="center"><b>3</b><br/><sub>gold marts<br/>contract-checked</sub></td>
<td align="center"><b>4</b><br/><sub>load strategies<br/>FULL · APPEND · MERGE · SCD2</sub></td>
<td align="center"><b>7</b><br/><sub>data-quality rule types<br/>quarantine · warn · fail</sub></td>
<td align="center"><b>85</b><br/><sub>automated tests<br/>unit + end-to-end</sub></td>
<td align="center"><b>500K</b><br/><sub>row MERGE benchmark<br/>replay writes 0 rows</sub></td>
<td align="center"><b>7</b><br/><sub>Databricks jobs as code<br/>load · ops · governance</sub></td>
<td align="center"><b>0</b><br/><sub>secrets in source control<br/>managed identity</sub></td>
</tr>
</table>

## Contents

1. [Executive summary](#executive-summary)
2. [Overview](#overview)
3. [Architecture](#architecture)
4. [Table load lifecycle](#table-load-lifecycle)
5. [Core capabilities](#core-capabilities)
6. [Correctness guarantees](#correctness-guarantees)
7. [Reliability guarantees](#reliability-guarantees)
8. [Verification](#verification)
9. [Performance and scale](#performance-and-scale)
10. [Platform operations](#platform-operations)
11. [Observability](#observability-and-operations)
12. [Security and governance](#security-and-governance)
13. [CI/CD and environments](#cicd)
14. [Data model](#data-model)
15. [Getting started](#getting-started)
16. [Repository structure](#repository-structure)
17. [Architecture decisions](#architecture-decisions)
18. [Release notes](#release-notes)
19. [Roadmap](#roadmap)

---

## Executive summary

| | |
|---|---|
| **Problem** | A hospital network needs one trusted view of patients, clinicians, facilities, lab results and insurers. The data comes from an internal PostgreSQL system and from partner CSV drops that arrive late, are re-sent with corrections, contain duplicates and invalid values, and change schema without notice. Building one pipeline per table makes every new source a project and every defect a pattern to fix N times. |
| **Solution** | A **metadata-driven lakehouse framework**. Tables, load strategy, watermarks, keys, data-quality rules, schema policy and PII classification are declared once in YAML. **One** orchestration pipeline (Azure Data Factory) and **one** transformation entry point (Databricks) load every table through tested generic loaders (FULL, APPEND, hash-checked MERGE, single-statement SCD2) into Delta Lake on Unity Catalog. |
| **Outcome** | A new table is onboarded with **one metadata entry and a pull request**, with no new pipeline or notebook. Replays write **0 rows**. Broken partner files are stopped by a circuit breaker **without touching Silver or publishing partial Gold**. The framework is covered by **85 automated tests**, including a seven-run end-to-end scenario on real PostgreSQL and real Delta tables. |

### Capability map

| Area | What is implemented |
|---|---|
| **Metadata as code** | YAML → validated → compiled into an idempotent T-SQL seed; CI drift check; tables are deactivated, never deleted |
| **Control plane** | `ctrl` schema on Azure SQL with a six-procedure API, a JSON run contract between ADF and Databricks, run/table/rule audit, forward-only watermarks |
| **Ingestion** | PostgreSQL watermark queries, partner files by modified-time window with a half-open `[from, to)` interval, batch-scoped landing paths |
| **Processing** | Standardise → type → validate → dedupe → hash → schema contract → FULL / APPEND / MERGE / SCD2, with `replaceWhere` Bronze writes per batch |
| **Data quality** | 7 rule types plus type-cast validation; QUARANTINE / WARN / FAIL actions; threshold circuit breaker; the same engine as the Gold publish contract |
| **Serving** | Dependency-aware Gold with write-audit-publish, a Lakeview dashboard and Genie |
| **Governance** | Unity Catalog catalog per environment, group grants, PII column masks generated from metadata, no secrets in Git |
| **Operations** | Metadata-driven integrity checks (keys, SCD2 history), hourly freshness SLAs, nightly OPTIMIZE / statistics / VACUUM, weekly governance audit, dry-run-first point-in-time restore, with every result stored in `ops` |
| **Delivery** | Databricks Asset Bundle (dev/prod), ADF ARM deployment with trigger stop/start, GitHub Actions with OIDC, a versioned release package |

---

## Overview

CareSync consolidates a hospital network's **internal PostgreSQL system** (hospitals, doctors,
patients) and **external partner feeds** (lab results, insurers delivered as CSV files) into a
governed Delta Lake medallion architecture on Azure, serving clinical analytics through
Databricks Lakeview and Genie.

The platform is built as a **metadata-driven framework**. Tables, load behaviour, watermarks,
keys, data-quality rules, schema policy and PII classification are declared once in
version-controlled YAML. A single orchestration pipeline and a single transformation notebook
load every table.

| Concern | Conventional per-table pipelines | CareSync |
|---|---|---|
| Onboarding a table | New pipeline, notebook and SQL | One metadata entry and a pull request |
| Incremental logic | Re-implemented per table | One tested implementation with monotonic watermarks |
| Partner data quality | Load failures or silent bad data | Row-level quarantine with reasons; circuit breaker for broken files |
| Re-delivered records | Duplicates | Hash-checked MERGE; replays write nothing |
| Partial failures | Dashboards show half-refreshed data | Dependent gold tables skipped; write-audit-publish |
| Operability | Pipeline logs only | Run, table and rule-level audit; status e-mail on every run |

---

## Architecture

<p align="center">
  <img src="docs/images/architecture.svg" alt="CareSync architecture" width="100%"/>
</p>

```mermaid
flowchart LR
    classDef src fill:#eff6ff,stroke:#3b82f6,color:#1e3a8a
    classDef ctl fill:#fefce8,stroke:#ca8a04,color:#713f12
    classDef adf fill:#ecfeff,stroke:#06b6d4,color:#155e75
    classDef brz fill:#fdf0e6,stroke:#c2763a,color:#7c3d12
    classDef slv fill:#f1f5f9,stroke:#64748b,color:#1e293b
    classDef gld fill:#fef9c3,stroke:#ca8a04,color:#713f12
    classDef bad fill:#fef2f2,stroke:#ef4444,color:#991b1b
    classDef out fill:#f5f3ff,stroke:#8b5cf6,color:#5b21b6

    YML["metadata/*.yml"]:::ctl -->|generated T-SQL| CTRL[("Azure SQL<br/>ctrl schema")]:::ctl
    PG[("PostgreSQL")]:::src -->|watermark query| ADF
    CSV[/"Partner CSV<br/>ADLS Gen2"/]:::src -->|modified-time window| ADF
    CTRL <-->|"stored procedures<br/>JSON run contract"| ADF["Azure Data Factory<br/>PL_MASTER"]:::adf
    ADF --> LND[("Landing<br/>UC volume")]:::slv
    LND --> BRZ[("Bronze")]:::brz --> SLV[("Silver")]:::slv --> GLD[("Gold")]:::gld
    BRZ -.->|rejected rows| QUA[("Quarantine")]:::bad
    GLD --> DASH["Lakeview · Genie"]:::out
    ADF --> MAIL["Run report<br/>Logic App"]:::out
```

| Component | Responsibility |
|---|---|
| **Azure Data Factory** | Scheduling, fan-out, source copy, retries, audit calls, alerting. Contains no business logic or table names. |
| **Azure SQL (`ctrl` schema)** | Pipeline state: table configuration, DQ rules, watermarks, run/table/rule audit. Accessed exclusively through six stored procedures. |
| **Azure Databricks** | All transformation through two generic notebooks backed by the `caresync` Python package. Never connects to the control database. |
| **Unity Catalog** | Catalog per environment, schemas per layer, landing volume, group-based grants, PII column masks. |
| **Key Vault** | Source credentials and the Logic App endpoint; read at run time with managed identity. |

---

## Table load lifecycle

```mermaid
sequenceDiagram
    autonumber
    participant ADF as Azure Data Factory
    participant SQL as Azure SQL (ctrl)
    participant ADLS as ADLS landing
    participant DBX as Databricks

    ADF->>SQL: usp_start_table_run(run_id, table_id)
    SQL-->>ADF: config_json, extract_query, landing_folder, [watermark, window_end)
    ADF->>ADLS: Copy source to landing/<system>/<table>/run_date=…/run_id=…
    ADF->>DBX: nb_source_to_silver(config_json, catalog)
    Note over DBX: bronze (replaceWhere batch)<br/>standardise, type, validate<br/>dedupe, hash, schema contract<br/>FULL / APPEND / MERGE / SCD2
    DBX-->>ADF: rows, quarantined, dq_results, new_watermark, schema_changes
    ADF->>SQL: usp_end_table_run(status, result_json)
    Note over SQL: audit_log and dq_result written<br/>watermark advanced on success, forward only
```

---

## Core capabilities

### Metadata as code

```yaml
- table_name: lab_results
  source_system: adls_csv
  load_type: MERGE
  watermark_type: FILE_MODIFIED
  merge_keys: [lab_result_id]
  dedupe_order_by: reported_at
  allow_schema_evolution: true
  cluster_by: [test_date]
  schema_hints:
    lab_result_id: bigint
    test_date: date
    result_value: "decimal(10,2)"
    reported_at: timestamp
```

Metadata is validated on load and compiled into an idempotent T-SQL `MERGE` seed
(`sql/control/04_seed_metadata.sql`). CI fails if the generated seed differs from the YAML.
Tables removed from metadata are deactivated, never deleted, preserving audit history.

### Load strategies

| Strategy | Semantics | Used for |
|---|---|---|
| `FULL` | Snapshot replace; captures hard deletes | insurer reference file |
| `APPEND` | Insert-only; with keys, existing keys are ignored | immutable event feeds |
| `MERGE` | SCD1 upsert; rewrites only rows whose SHA-256 content hash changed | hospitals, doctors, lab results |
| `SCD2` | Full history in one atomic staged-updates MERGE | patients |

| patient_id | city | effective_from | effective_to | is_current |
|---|---|---|---|---|
| 2500 | Austin | 2026-11-28 05:00 | 2026-11-29 05:00 | false |
| 2500 | Dallas | 2026-11-29 05:00 | | true |

### Data quality

```yaml
- {table: lab_results, rule_name: result_status_valid, rule_type: ACCEPTED_VALUES,
   column: result_status, params: {values: [Normal, Abnormal, Critical]}, action: QUARANTINE}
- {table: lab_results, rule_name: batch_mostly_valid, rule_type: EXPRESSION,
   params: {expr: "result_status IS NOT NULL"}, action: FAIL, threshold_pct: 50}
- {table: patient_360, rule_name: pk_unique, rule_type: UNIQUE, column: patient_id, action: FAIL}
```

```mermaid
flowchart LR
    B[Batch] --> C{Castable to<br/>declared types?}
    C -- no --> Q[(Quarantine<br/>with reasons)]
    C -- yes --> R{Row rules}
    R -- QUARANTINE rule failed --> Q
    R -- WARN rule failed --> S[(Silver)]
    R -- passed --> S
    R -. FAIL rule over threshold .-> X[["Table failed<br/>silver untouched<br/>dependent gold skipped"]]
    style Q fill:#fef2f2,stroke:#ef4444
    style X fill:#fee2e2,stroke:#b91c1c
    style S fill:#f1f5f9,stroke:#64748b
```

Rule types: `NOT_NULL`, `ACCEPTED_VALUES`, `RANGE`, `REGEX`, `EXPRESSION`, `UNIQUE`,
`ROW_COUNT_MIN`, plus implicit type-cast validation. Row rules evaluate in a single pass.
Gold tables use the same engine as publish contracts. See [docs/data-quality.md](docs/data-quality.md).

### Schema contracts

| Source change | `allow_schema_evolution: false` | `allow_schema_evolution: true` |
|---|---|---|
| New column | Load fails with an actionable error | Column added; existing rows NULL |
| Missing column | Filled with NULL; reported | Filled with NULL; reported |
| Type change | Cast to contract type; reported | Cast to contract type; reported |

### Governance

PII columns declared in metadata (`pii_columns`) are converted to Unity Catalog column masks
at deployment. Members of `caresync_pii_readers` see clear values; all other principals see
redacted names and year-only dates. Analysts are granted the gold schema only.

<details>
<summary><b>Run contract and notebook result</b></summary>

```json
{
  "table_id": 4, "table_name": "lab_results", "stage": "SOURCE_TO_SILVER",
  "source_system": "adls_csv", "load_type": "MERGE", "watermark_type": "FILE_MODIFIED",
  "merge_keys": "lab_result_id", "dedupe_order_by": "reported_at",
  "schema_hints": {"lab_result_id": "bigint", "test_date": "date", "result_value": "decimal(10,2)"},
  "watermark_from": "2026-11-27T05:00:01.123Z", "window_end": "2026-11-28T05:00:00.456Z",
  "landing_folder": "adls_csv/lab_results/run_date=2026-11-28/run_id=<adf-run-id>",
  "dq_rules": [{"rule_name": "result_status_valid", "rule_type": "ACCEPTED_VALUES", "action": "QUARANTINE"}]
}
```

```json
{"status": "SUCCESS", "rows_read": 11, "rows_inserted": 4, "rows_updated": 1,
 "rows_quarantined": 5, "duplicates_dropped": 1, "new_watermark": "2026-11-28T05:00:00.456",
 "dq_results": [{"rule_name": "type_cast", "failed_count": 1, "failed_pct": 9.09, "passed": false}],
 "schema_changes": []}
```

Full specification: [docs/control-framework.md](docs/control-framework.md)
</details>

---

## Correctness guarantees

These invariants are enforced by the framework and asserted by the test suite and the benchmark.

| # | Invariant | Mechanism | Evidence |
|---|---|---|---|
| I1 | **Re-running a batch never duplicates data** | Bronze written with `replaceWhere` on `_batch_id`; Silver through keyed MERGE | Integration run 7 (retry with the same run id) |
| I2 | **Replaying already-loaded data writes nothing** | SHA-256 row hash: MERGE updates only rows whose content changed; SCD2 opens no version for unchanged rows | Benchmark replay: 0 rows written (75,267-row MERGE replay; 5,000-row SCD2 replay) |
| I3 | **No data is skipped between runs** | Watermark advances only on success, forward only; inclusive boundary plus hash-checked MERGE; one window end per run | Integration runs 2–5 |
| I4 | **One row per business key in Silver** | In-batch dedupe by `dedupe_order_by`, then keyed MERGE | Benchmark: Silver row count = distinct business keys (524,806) |
| I5 | **Exactly one current SCD2 version per key** | Single atomic staged-updates MERGE ([ADR-002](docs/adr/002-scd2-single-merge.md)) | Benchmark: 0 keys with more than one current row |
| I6 | **Invalid rows are never silently dropped** | Row-level quarantine with reasons, per-rule results in `ctrl.dq_result` | Integration run 3: 5 rows quarantined with reasons |
| I7 | **Consumers never see a half-refreshed or contract-violating Gold** | Upstream failure → dependent Gold skipped; contract checked before overwrite | Integration run 5; Gold contract tests |

---

## Reliability guarantees

| Scenario | Behaviour |
|---|---|
| Activity retry or rerun of the same run | Bronze writes use `replaceWhere` on the batch id; no duplication; attempt counter audited |
| Run fails part-way | Watermarks advance only on success; the next run re-reads the same window |
| Rows sharing the watermark timestamp | Inclusive boundary plus hash-checked MERGE; no loss, no duplication |
| Files arriving during a run | Single window end per run with a half-open `[from, to)` interval |
| Corrected records re-sent by a partner | MERGE on business key; latest `reported_at` wins |
| Predominantly invalid partner file | Circuit breaker fails the table; silver unchanged; dependent gold skipped; other tables continue |
| Gold build violates its contract | Checked before overwrite; previous version remains published |
| Cancelled or timed-out run | Orphaned in-progress entries closed as failed; status e-mail still sent |
| Overlapping schedules | Master pipeline concurrency set to 1 |

---

## Verification

The integration suite executes the production Databricks code against a real PostgreSQL
instance, partner files with real modification times and real Delta tables, following the
same control flow as `PL_MASTER`.

| Run | Scenario | Outcome |
|:-:|---|---|
| 1 | Initial load | 50 hospitals, 500 doctors, 5,000 patients, 8,228 lab results, 25 insurers; 3 gold marts |
| 2 | Incremental changes and second partner drop | Only changed rows written; 2 SCD2 versions; insurer snapshot replaced (30 rows) |
| 3 | Partner file with defects | Corrected result updated in place; in-file duplicate resolved; 5 rows quarantined with reasons |
| 4 | No source changes | Zero inserts and zero updates across all tables |
| 5 | Predominantly invalid partner file | Table failed by circuit breaker; dependent gold skipped; watermark held; run `PARTIAL` |
| 6 | Corrected file with an additional column | Recovered; schema evolved; history preserved |
| 7 | Retry of run 6 with the same run id | No duplication in bronze or silver; second attempt audited |

| Suite | Tests | Coverage |
|---|---:|---|
| `tests/unit` | 72 | Run contract, transforms, DQ engine, MERGE/SCD2 loaders, schema contracts, metadata, governance SQL, ADF static validation, operations (integrity SQL executed on Spark, freshness, retention guard, mask drift, restore validation) |
| `tests/integration` | 13 | Seven-run end-to-end scenario: PostgreSQL to landing, bronze, silver, quarantine and gold |

Local and CI runs write real Delta tables through delta-rs behind the same `TableStore`
interface used on Databricks; see [ADR-003](docs/adr/003-local-testing-with-delta-rs.md).

---

## Performance and scale

Measured with `local/benchmark.py` (run 2026-11-30) on a 2 vCPU / 7.8 GB machine running Spark 4.0.1 in local mode with delta-rs. Full results: [docs/benchmarks.md](docs/benchmarks.md) and [docs/benchmarks.json](docs/benchmarks.json).

| Workload | Volume | Result |
|---|---:|---|
| Initial load, partner CSV to Silver (MERGE) | 500,000 rows | 23.2 s, about **21,600 rows/s**, including typing, validation, hashing and dedupe |
| Incremental batch: 10% corrections, 5% new, 1% invalid, duplicates | 75,267 rows | 9.5 s: **49,621 updated, 24,806 inserted, 573 quarantined, 267 duplicates removed** |
| Replay of the same batch | 75,267 rows | 9.5 s: **0 rows written** |
| Silver integrity after both batches | 524,806 rows | Row count = distinct business keys |
| SCD Type 2, 5% of records changed | 100,000 patients | 3.7 s: **5,000 versions expired, 5,000 created**; **0 keys** with more than one current row |
| SCD Type 2 replay | 5,000 rows | **0 rows written** |
| Full orchestration flow (5 Silver + 3 Gold tables per run) | 4 runs | 41.7 s in total; 7.8 s for a run with no source changes |
| Test suite (lint, seed drift, 72 unit, 13 integration on PostgreSQL 16 + Spark + Delta) | 85 tests | all passing |

These figures prove correctness and idempotency at volume on one small machine; they are not a forecast of Databricks throughput. The local harness collects each batch to the driver for the delta-rs writer, so its ceiling is driver memory: a 1,000,000-row run exceeds 7.8 GB. On Databricks, Delta writes are distributed across executors and that limit does not apply.

---|---:|---|
| Initial load, partner CSV to silver (MERGE) | 500,000 rows | 18.6 s, about 26,900 rows/s, including typing, validation and hashing |
| Incremental batch: 10% corrections, 5% new, 1% invalid, duplicates | 75,267 rows | 8.7 s; 49,621 updated, 24,806 inserted, 573 quarantined, 267 duplicates removed |
| Replay of the same batch | 75,267 rows | 8.3 s; 0 rows written |
| Silver integrity after both batches | 524,806 rows | Row count equals distinct business keys |
| SCD Type 2, 5% of records changed | 100,000 patients | 2.7 s; 5,000 versions expired and 5,000 created; 0 keys with more than one current row |
| SCD Type 2 replay | 5,000 rows | 0 rows written |
| Full orchestration flow, 8 tables per run | 4 runs | 33.7 s in total; 6.0 s for a run with no source changes |

These figures establish correctness and idempotency at volume on a single small machine.
They are not a forecast of Databricks cluster throughput, which scales with cluster size.

---

## Platform operations

Operations are **metadata-driven** like loading. Every job below iterates over `metadata/tables.yml`, so a table onboarded with one metadata entry is automatically integrity-checked, freshness-monitored, maintained, audited and restorable, with no extra code. The logic lives in a tested module ([`caresync/operations.py`](databricks/src/caresync/operations.py)); the notebooks are thin entry points.

| Job (Asset Bundle) | Notebook | Schedule (UK time) | What it does | Output |
|---|---|---|---|---|
| `caresync_platform_setup` | [`nb_platform_setup`](databricks/notebooks/nb_platform_setup.py) | after every deploy | Catalog, schemas, landing volume, masking functions, grants, PII masks, calendar | Unity Catalog objects |
| `caresync_rebuild_gold` | [`nb_rebuild_gold`](databricks/notebooks/nb_rebuild_gold.py) | on demand | Rebuild every Gold mart from current Silver with contract checks | Gold tables |
| `caresync_data_integrity` | [`nb_data_integrity`](databricks/notebooks/nb_data_integrity.py) | daily 06:30 | Null and duplicate business keys; SCD2: one current version per key, no key without a current version, valid and non-overlapping validity intervals | `ops.integrity_results`, job fails on violation |
| `caresync_freshness_monitor` | [`nb_freshness_monitor`](databricks/notebooks/nb_freshness_monitor.py) | hourly | Age of the last **data-changing** Delta commit per Silver/Gold table (maintenance commits ignored); OK / AT_RISK / BREACHED | `ops.freshness_results`, job fails on breach |
| `caresync_table_maintenance` | [`nb_table_maintenance`](databricks/notebooks/nb_table_maintenance.py) | nightly 02:00 | `OPTIMIZE`, column statistics and `VACUUM` for bronze, silver, quarantine and gold; retention below 7 days is rejected | `ops.maintenance_log` |
| `caresync_governance_audit` | [`nb_governance_audit`](databricks/notebooks/nb_governance_audit.py) | weekly, Monday 07:00 | Every PII column declared in metadata carries a column mask; analysts hold no privilege below Gold | `ops.governance_audit`, job fails on drift |
| `caresync_restore_table` | [`nb_restore_table`](databricks/notebooks/nb_restore_table.py) | manual | Point-in-time `RESTORE` of one metadata-managed table by version or timestamp; **dry run by default**, showing history and row-count impact first | `ops.restore_log` |

The integrity SQL is not only generated but **executed in the unit tests on Spark** against SCD2 data seeded with each kind of defect. Every check must find exactly the defects planted and report zero on a clean history.

---

## Observability and operations

| Signal | Where | Use |
|---|---|---|
| Run report e-mail | Logic App, sent after **every** run (`<ENV> \| SUCCESS/PARTIAL/FAILED \| CARESYNC \| PL_MASTER`) | Morning check without opening a portal |
| Latest status per table | `ctrl.vw_table_latest_status` | Which tables failed or were skipped, and why |
| Run history | `ctrl.vw_pipeline_run_history` | Duration and outcome trends per run |
| Data-quality trend | `ctrl.vw_dq_trend`, `ctrl.dq_result` | Partner data quality over time, per rule |
| Run drill-down | `EXEC ctrl.usp_get_run_summary @run_id` | Full audit of one run: tables, rows, rules, errors |
| Quarantined rows | `quarantine.<table>` | Rejected records with reasons, shareable with the partner |
| Integrity history | `ops.integrity_results` | Key and SCD2 integrity per table per day |
| Freshness history | `ops.freshness_results` | Hourly age of every Silver and Gold table against its SLA |
| Governance drift | `ops.governance_audit` | Missing PII masks, over-privileged analyst grants |
| Change control | `ops.maintenance_log`, `ops.restore_log` | What was optimised, vacuumed or restored, when and with what effect |

The [operations runbook](docs/runbook.md) maps each failure signature (circuit breaker, schema drift, skipped Gold, contract violation, stuck runs, backfills) to a safe recovery action. Reruns are always safe because of invariants I1–I3.

---

## Security and governance

- **No secrets in source control.** ADF uses its system-assigned managed identity for Azure SQL, ADLS, Key Vault and Databricks. The source credentials and the alert endpoint are read from Key Vault at run time.
- **Environment isolation.** One Unity Catalog catalog per environment (`adb_caresync_dev`, `adb_caresync`), schemas per layer, and a governed landing volume on an external location.
- **Least privilege.** Analysts are granted the Gold schema only. Production bundle jobs run as a service principal, and job clusters are constrained by a cluster policy (single-user mode, fixed runtime and node types).
- **Continuous verification.** A weekly audit compares the masks and grants actually present in Unity Catalog with what metadata declares, and fails on drift.
- **PII by declaration.** Columns listed in `pii_columns` are compiled into Unity Catalog column masks at deployment. `caresync_pii_readers` see clear values; everyone else sees redacted strings and year-only dates.
- **Keyless delivery.** CI/CD authenticates through GitHub OIDC federated to Entra ID, so no long-lived tokens are stored in GitHub.

---

## CI/CD

```mermaid
flowchart LR
    PR([Pull request]) --> L[Lint and<br/>seed drift check]
    PR --> U[Unit tests]
    U --> I[Integration tests<br/>PostgreSQL, Spark, Delta]
    PR --> V[ADF validation<br/>and ARM export]
    PR --> BV[Bundle validation]
    M([Merge to main]) --> P[Package<br/>versioned release + checksums]
    P --> D1[Dev: control DB,<br/>bundle deploy, UC setup]
    T([Release tag]) --> P2[Package] --> AP{{Production approval}}
    AP --> D2[Prod: control DB, bundle,<br/>ADF ARM with trigger stop/start]
    style AP fill:#fef9c3,stroke:#ca8a04
```

| | **dev** | **prod** |
|---|---|---|
| Unity Catalog | `adb_caresync_dev` | `adb_caresync` |
| Data Factory | Git-integrated authoring factory | Deployed from the exported ARM template |
| Asset Bundle | `development` mode (per-user) | `production` mode, runs as a service principal |
| Schedule | manual | `TGR_CARESYNC_DAILY`, 05:00 UK time |
| Promotion | on merge to `main` | on release tag, after required-reviewer approval |

- Every push produces a **versioned release package** (bundle, metadata, control-DB SQL, ADF resources) with SHA-256 checksums, after verifying that the control-database seed matches the metadata.
- Deployment stages run when the target environment's Azure variables are configured. Authentication is GitHub OIDC federated to Entra ID; no secrets are stored in GitHub.
- The development factory is Git-integrated; production is deployed from the exported ARM template with environment parameters, stopping and restarting triggers around the deployment.
- All deployment steps are idempotent: control-database scripts, metadata seed and Unity Catalog setup.

Details: [docs/deployment.md](docs/deployment.md)

---

## Data model

| Gold table | Grain | Sources | Contract |
|---|---|---|---|
| `patient_360` | One row per patient (current version) | patients, hospitals, insurance_providers, lab_results | Unique `patient_id`; non-empty |
| `hospital_daily_summary` | One row per hospital per day | lab_results, hospitals, calendar | Unique (hospital, day); rates within 0–100 |
| `lab_test_trends` | One row per test per month | lab_results, calendar | Unique (test, year, month) |

Source-to-target mapping: [docs/sttm_silver_to_gold.xlsx](docs/sttm_silver_to_gold.xlsx).

---

## Getting started

```bash
git clone https://github.com/Srinivas-49/caresync-metadata-driven-lakehouse
cd caresync-metadata-driven-lakehouse
make install
make test
make e2e
```

Requirements: Python 3.11+, Java 17+. No cloud resources are needed for local execution.

| Command | Purpose |
|---|---|
| `make lint` | Ruff and metadata seed drift check |
| `make unit` | Unit tests |
| `make integration` | End-to-end scenario |
| `make e2e` | Run the scenario and print run reports |
| `make seed` | Regenerate the control-database seed from metadata |

Azure deployment: [docs/deployment.md](docs/deployment.md) · Operations: [docs/runbook.md](docs/runbook.md)

### Onboarding a new source table

1. Add the table to `metadata/tables.yml` and its rules to `metadata/dq_rules.yml`.
2. Run `make seed`.
3. Open a pull request; CI validates metadata and runs the full test suite.
4. Merge; CD applies the metadata and the next scheduled run loads the table.

---

## Repository structure

```
├── metadata/                 Table and data-quality definitions
├── sql/
│   ├── control/              ctrl schema, stored procedures, views, generated seed
│   └── source/postgres/      Source schema and incremental change scripts
├── adf/                      Data Factory resources (pipelines, datasets, linked services, trigger)
├── databricks/
│   ├── src/caresync/         Framework package
│   ├── notebooks/            Entry points: load, gold, platform setup, integrity, freshness,
│   │                         maintenance, governance audit, restore
│   ├── sql/                  Gold marts and reference data
│   ├── resources/            Asset Bundle job definitions
│   └── dashboards/           Lakeview dashboard
├── databricks.yml            Asset Bundle configuration (dev, prod)
├── local/                    Local execution harness and benchmark
├── tests/                    Unit and integration tests
├── tools/                    Metadata loader and seed generator
├── data/sample/              Synthetic source data
└── docs/                     Architecture, operations and decision records
```

---

## Architecture decisions

| Record | Decision |
|---|---|
| [ADR-001](docs/adr/001-json-run-contract.md) | Orchestrator passes a JSON run contract; compute never reads the control database |
| [ADR-002](docs/adr/002-scd2-single-merge.md) | SCD Type 2 through a single staged-updates MERGE |
| [ADR-003](docs/adr/003-local-testing-with-delta-rs.md) | Local and CI testing on real Delta tables behind a storage interface |
| [ADR-004](docs/adr/004-adf-orchestrates-databricks-executes.md) | Azure Data Factory orchestrates; Databricks executes |

Scaling considerations are documented in [docs/architecture.md](docs/architecture.md#scaling-considerations-what-changes-at-100x).

---

## Release notes

**2.1**: a metadata-driven platform operations layer: data-integrity checks (keys and SCD2 history), freshness SLAs on Delta commit history, nightly table maintenance with a retention guard, a governance drift audit, a dry-run-first point-in-time restore, an `ops` schema for operational history, and a versioned release package in CD.

**2.0**: consolidates the previous Data Factory and Databricks repositories and resolves
eleven defects, including trigger scheduling, watermark race conditions, failure auditing and
failure alerting. It also removes stored credentials in favour of managed identity.
See [docs/changelog-v2.md](docs/changelog-v2.md).

---

## Roadmap

- Auto Loader for landing to bronze at higher file volumes
- Incremental gold from silver Change Data Feed
- Soft-delete handling for change-data-capture sources
- Per-table freshness SLA thresholds declared in metadata (a single SLA is enforced today)
- Operational dashboards over `ctrl.audit_log` and `ctrl.dq_result`

---

<div align="center">
<sub>All data in this repository is synthetic. Maintained by <a href="https://github.com/Srinivas-49">Srinivasareddy Medagam</a>. MIT License.</sub>
</div>
