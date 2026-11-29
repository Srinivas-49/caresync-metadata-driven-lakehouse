<div align="center">

# CareSync

### Metadata-Driven Healthcare Lakehouse on Azure

One generic pipeline · every table defined as metadata · no table-specific code

[![CI](https://github.com/Srinivas-49/caresync-metadata-driven-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/Srinivas-49/caresync-metadata-driven-lakehouse/actions/workflows/ci.yml)
[![CD](https://github.com/Srinivas-49/caresync-metadata-driven-lakehouse/actions/workflows/cd.yml/badge.svg)](https://github.com/Srinivas-49/caresync-metadata-driven-lakehouse/actions/workflows/cd.yml)
![Tests](https://img.shields.io/badge/tests-75%20passing-2ea44f)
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
<td align="center"><b>75</b><br/><sub>automated tests<br/>unit + end-to-end</sub></td>
<td align="center"><b>500K</b><br/><sub>row MERGE benchmark<br/>replay writes 0 rows</sub></td>
<td align="center"><b>0</b><br/><sub>secrets in source control<br/>managed identity</sub></td>
</tr>
</table>

## Contents

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Table load lifecycle](#table-load-lifecycle)
4. [Core capabilities](#core-capabilities)
5. [Reliability guarantees](#reliability-guarantees)
6. [Verification](#verification)
7. [Performance and scale](#performance-and-scale)
8. [CI/CD](#cicd)
9. [Data model](#data-model)
10. [Getting started](#getting-started)
11. [Repository structure](#repository-structure)
12. [Architecture decisions](#architecture-decisions)
13. [Release notes](#release-notes)
14. [Roadmap](#roadmap)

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
| `tests/unit` | 62 | Run contract, transforms, DQ engine, MERGE/SCD2 loaders, schema contracts, metadata, governance SQL, ADF static validation |
| `tests/integration` | 13 | Seven-run end-to-end scenario: PostgreSQL to landing, bronze, silver, quarantine and gold |

Local and CI runs write real Delta tables through delta-rs behind the same `TableStore`
interface used on Databricks; see [ADR-003](docs/adr/003-local-testing-with-delta-rs.md).

---

## Performance and scale

Measured with `local/benchmark.py` on a 2 vCPU / 7.8 GB machine running Spark 4.0.1 in local mode. Full results: [docs/benchmarks.md](docs/benchmarks.md).

| Workload | Volume | Result |
|---|---:|---|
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

## CI/CD

```mermaid
flowchart LR
    PR([Pull request]) --> L[Lint and<br/>seed drift check]
    PR --> U[Unit tests]
    U --> I[Integration tests<br/>PostgreSQL, Spark, Delta]
    PR --> V[ADF validation<br/>and ARM export]
    PR --> BV[Bundle validation]
    M([Merge to main]) --> D1[Dev: control DB,<br/>bundle deploy, UC setup]
    T([Release tag]) --> AP{{Production approval}}
    AP --> D2[Prod: control DB, bundle,<br/>ADF ARM with trigger stop/start]
    style AP fill:#fef9c3,stroke:#ca8a04
```

- Authentication through GitHub OIDC federated credentials; no secrets stored in GitHub.
- The development factory is Git-integrated; production is deployed from the exported ARM template with environment parameters.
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
│   ├── notebooks/            Entry points for ADF and bundle jobs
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

Version 2 consolidates the previous Data Factory and Databricks repositories and resolves
eleven defects, including trigger scheduling, watermark race conditions, failure auditing and
failure alerting. It also removes stored credentials in favour of managed identity.
See [docs/changelog-v2.md](docs/changelog-v2.md).

---

## Roadmap

- Auto Loader for landing to bronze at higher file volumes
- Incremental gold from silver Change Data Feed
- Soft-delete handling for change-data-capture sources
- Per-table freshness SLAs with alerting
- Operational dashboards over `ctrl.audit_log` and `ctrl.dq_result`

---

<div align="center">
<sub>All data in this repository is synthetic. Maintained by <a href="https://github.com/Srinivas-49">Srinivasareddy Medagam</a>. MIT License.</sub>
</div>
