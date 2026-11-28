# CareSync — Metadata-Driven Healthcare Lakehouse on Azure

[![ci](https://github.com/Srinivas-49/caresync-metadata-driven-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/Srinivas-49/caresync-metadata-driven-lakehouse/actions/workflows/ci.yml)

An end-to-end batch data platform for a hospital network. It ingests an internal
PostgreSQL system and external partner files, then publishes clinical analytics,
on **Azure Data Factory + Azure Databricks (Delta Lake, Unity Catalog) + Azure SQL**.

The core idea: **no table-specific code anywhere**. Every table is described once
in YAML. A single generic ADF pipeline and a single generic Databricks notebook load
all of them, including watermarking, deduplication, data-quality rules, SCD Type 2
history, schema-drift handling, PII masking and auditing. Adding a source table is a
metadata change, not an engineering project.

![Architecture](docs/images/architecture_original.png)

---

## What it does

| Capability | How |
|---|---|
| **Metadata-driven orchestration** | `metadata/*.yml` → generated, idempotent T-SQL seed → `ctrl` schema in Azure SQL. ADF reads it through stored procedures and passes each table a self-contained **JSON run contract**. |
| **4 load strategies** | `FULL` snapshot, `APPEND` (insert-only on keys), `MERGE` (SCD1, hash-checked so unchanged rows aren't rewritten), `SCD2` (full history via a single atomic *staged-updates* MERGE). |
| **Incremental extraction** | Column watermarks for databases; file-modified-time windows `[from, to)` for partner files. Watermarks advance only on success and **never move backwards**. |
| **Data-quality engine** | 7 rule types driven from YAML, with 3 actions: `QUARANTINE` (bad rows go to `quarantine.<table>` with reasons), `WARN` (counted), `FAIL` (circuit breaker over a % threshold). Values that can't be cast to the declared type are quarantined automatically. |
| **Schema contracts** | New source column: auto-added only if the table opts in, otherwise the load fails loudly. Missing column: filled with NULL and reported. Type drift: cast to the contract type. |
| **Dependency-aware gold** | A gold table is **skipped** (and audited as such) if any upstream silver table failed in the same run, so dashboards never show a half-refreshed picture. |
| **Write-audit-publish** | Gold contracts (unique keys, ranges, non-empty) are checked *before* the overwrite, so a failed check leaves yesterday's good version in place. |
| **Idempotent and retry-safe** | Bronze is `replaceWhere` per batch. MERGE and SCD2 are no-ops on replay. ADF activity retries and whole-run reruns never duplicate data (tested). |
| **Observability** | `ctrl.pipeline_run`, `ctrl.audit_log` (rows read/inserted/updated/quarantined, watermarks, attempts, errors), `ctrl.dq_result`, monitoring views, and a run-report e-mail sent on **success and failure**. |
| **Security and governance** | Managed identity everywhere (ADF → SQL, ADLS, Databricks, Key Vault). No PATs, keys or SAS URLs in Git. Unity Catalog grants by group; **PII column masks generated from `pii_columns` metadata**. |
| **CI/CD** | GitHub Actions: lint, 57 unit + 13 integration tests (a 7-run end-to-end scenario), Microsoft ADF validator, ARM export, Asset Bundle deploy. OIDC federated auth, prod gated by approval. |

---

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    PG[(Neon PostgreSQL<br/>hospitals, doctors, patients)]
    CSV[/ADLS 'source' container<br/>partner CSV drops/]
  end

  subgraph Control["Azure SQL — ctrl schema"]
    CFG[table_config<br/>dq_rule]
    WM[watermark]
    AUD[pipeline_run<br/>audit_log<br/>dq_result]
  end

  subgraph ADF["Azure Data Factory"]
    M[PL_MASTER] --> S2S[PL_SOURCE_TO_SILVER_MAIN<br/>ForEach table, batch 4]
    S2S --> T[PL_SOURCE_TO_SILVER<br/>copy → notebook → audit]
    M --> G[PL_SILVER_TO_GOLD<br/>dependency-aware]
    M --> E[PL_SEND_EMAIL<br/>always runs]
  end

  subgraph DBX["Azure Databricks + Unity Catalog"]
    L[(landing volume)] --> B[(bronze<br/>append-only)]
    B --> SV[(silver<br/>MERGE / SCD2)]
    B -. bad rows .-> Q[(quarantine)]
    SV --> GD[(gold)]
  end

  PG -- watermark query --> T
  CSV -- modified-time window --> T
  T --> L
  CFG -- JSON run contract --> T
  T -- metrics, DQ, new watermark --> AUD
  GD --> BI[Lakeview dashboard<br/>Genie]
  E --> LA[Logic App e-mail]
```

**One table, one run:**

```mermaid
sequenceDiagram
  participant ADF
  participant SQL as Azure SQL (ctrl)
  participant DBX as Databricks
  ADF->>SQL: usp_start_table_run(run_id, table_id)
  SQL-->>ADF: config_json (+ extract query, landing folder, watermark window)
  ADF->>ADF: Copy source → landing/<system>/<table>/run_date=…/run_id=…
  ADF->>DBX: nb_source_to_silver(config_json, catalog)
  DBX->>DBX: bronze (replaceWhere batch) → type → DQ → dedupe → hash → schema contract → MERGE/SCD2
  DBX-->>ADF: exit JSON {rows_*, new_watermark, dq_results, schema_changes}
  ADF->>SQL: usp_end_table_run(status, result_json)  ⟶ audit + dq_result + watermark (monotonic)
```

---

## Proven locally: the 7-run scenario

`tests/integration/test_e2e.py` runs the **production Databricks code** against a real
PostgreSQL, real files with modification times, and real Delta tables. Orchestration
follows the same control flow as `PL_MASTER`. Results from the latest run:

| Run | What happens | Outcome |
|---|---|---|
| 1 | Initial load: 50 hospitals, 500 doctors, 5,000 patients, 8,228 lab results, 25 insurers | all loaded, 3 gold tables built |
| 2 | `run_incremental_load.sql` + 2nd partner drop | hospitals 1 new / 1 updated, doctors 2 / 1, patients 3 new + 2 changed (2 versions expired, 2 new versions), insurers snapshot → 30 |
| 3 | Round-2 source changes + a **deliberately messy** lab file | resent result **updated in place**, in-file duplicate resolved to latest, **5 rows quarantined** with reasons, WARN rule counted (row still loads), padded value trimmed |
| 4 | Nothing changed | 0 inserts, 0 updates everywhere; file feeds report `NO_DATA` |
| 5 | Partner sends a mostly-broken file | `FAIL` circuit breaker → table `FAILED`, **all dependent gold `SKIPPED`**, watermark held, other tables unaffected, run `PARTIAL` |
| 6 | Fixed file arrives with a **new column** | recovers, column added (table opted in), old rows NULL |
| 7 | ADF retries run 6 with the **same run_id** | bronze not duplicated, silver unchanged, `attempt = 2` audited |

```bash
make install        # Java 17+ required for Spark
make test           # lint + 57 unit tests + 13 integration tests (~2 min)
make e2e            # run the scenario and print each run's report
```

> Local runs use **delta-rs** to write real Delta tables, so the MERGE semantics
> under test are Delta's own. On Databricks, the same `MergeSpec` is executed by
> Delta Lake on Spark (`DeltaSparkStore`). Only that thin storage adapter differs
> (see [ADR-003](docs/adr/003-local-testing-with-delta-rs.md)).

---

## Repository layout

```
├── metadata/                 tables.yml, dq_rules.yml   ← the only place tables are defined
├── sql/
│   ├── control/              ctrl schema: tables, stored procedures, views, generated seed
│   └── source/postgres/      source DDL + incremental change scripts (test data generators)
├── adf/                      Data Factory Git root: pipelines, datasets, linked services, trigger
├── databricks/
│   ├── src/caresync/         framework package (config, stores, transforms, quality, loaders, jobs, governance)
│   ├── notebooks/            thin wrappers called by ADF / bundle jobs
│   ├── sql/gold/             gold SQL (templated ${silver.table} refs), sql/reference/calendar.sql
│   ├── resources/            Asset Bundle job definitions
│   └── dashboards/           Lakeview dashboard
├── databricks.yml            Databricks Asset Bundle (dev / prod targets)
├── local/                    harness that runs the whole platform without Azure
├── tests/unit, tests/integration
├── tools/                    metadata loader + T-SQL seed generator
├── data/sample/              synthetic partner files (incl. an intentionally dirty one)
└── docs/                     architecture, control framework, runbook, deployment, ADRs, STTM
```

## Adding a new source table

1. Add an entry to `metadata/tables.yml` (and any rules to `metadata/dq_rules.yml`).
2. `make seed`, which regenerates `sql/control/04_seed_metadata.sql`.
3. Open a PR. CI validates the metadata, regenerates and diffs the seed, and runs the full test suite.
4. Merge. CD upserts the metadata into the control DB, and the next scheduled run loads the table.

No pipeline, notebook or SQL changes are needed.

## Documentation

- [Architecture and design](docs/architecture.md)
- [Control framework (ctrl schema, procedures, run contract)](docs/control-framework.md)
- [Data quality](docs/data-quality.md)
- [Deployment and CI/CD](docs/deployment.md)
- [Operations runbook](docs/runbook.md)
- [What changed from v1 (bugs fixed, upgrades)](docs/changelog-v2.md)
- Architecture decision records: [docs/adr](docs/adr)
- Source-to-target mapping: [docs/sttm_silver_to_gold.xlsx](docs/sttm_silver_to_gold.xlsx)

## Tech stack

Azure Data Factory · Azure Databricks · Delta Lake · Unity Catalog · PySpark · Spark SQL ·
Azure SQL Database (T-SQL) · ADLS Gen2 · Azure Key Vault · Logic Apps · PostgreSQL ·
Databricks Asset Bundles · GitHub Actions (OIDC) · pytest · delta-rs · Lakeview / Genie

All data in this repository is synthetic.
