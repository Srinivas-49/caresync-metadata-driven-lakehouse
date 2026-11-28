"""Unity Catalog governance generated from metadata.

PII columns are declared once in metadata/tables.yml (``pii_columns``);
this module turns them into column masks, so a new PII column is protected
by the next deployment without anyone writing a GRANT or ALTER by hand.
"""

from __future__ import annotations

from dataclasses import dataclass

ENGINEERS = "caresync_engineers"
ANALYSTS = "caresync_analysts"
PII_READERS = "caresync_pii_readers"


@dataclass(frozen=True)
class PiiTable:
    layer: str
    table: str
    columns: dict[str, str]  # column -> spark type


def bootstrap_statements(catalog: str, landing_location: str | None) -> list[str]:
    stmts = [f"CREATE CATALOG IF NOT EXISTS {catalog}"]
    for schema, comment in [
        ("landing", "Raw files as delivered (UC volume over ADLS 'landing' container)"),
        ("bronze", "Append-only raw history, one row per delivered record, tagged by batch"),
        ("silver", "Cleansed, typed, deduplicated, conformed (MERGE / SCD2)"),
        ("gold", "Business-level aggregates published to BI and Genie"),
        ("quarantine", "Rows rejected by data-quality rules, with reasons"),
        ("governance", "Masking functions and policies"),
    ]:
        stmts.append(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT '{comment}'")
    if landing_location:
        stmts.append(f"CREATE EXTERNAL VOLUME IF NOT EXISTS {catalog}.landing.raw LOCATION '{landing_location}'")
    stmts += [
        # Masks: members of the PII group see real values, everyone else sees redacted values.
        f"""CREATE OR REPLACE FUNCTION {catalog}.governance.mask_string(v STRING)
            RETURNS STRING
            COMMENT 'PII mask: clear text for {PII_READERS}, redacted otherwise'
            RETURN CASE WHEN is_account_group_member('{PII_READERS}') THEN v
                        WHEN v IS NULL THEN NULL ELSE concat(left(v, 1), '***') END""",
        f"""CREATE OR REPLACE FUNCTION {catalog}.governance.mask_date(v DATE)
            RETURNS DATE
            COMMENT 'PII mask: full date for {PII_READERS}, year only otherwise'
            RETURN CASE WHEN is_account_group_member('{PII_READERS}') THEN v
                        ELSE make_date(year(v), 1, 1) END""",
    ]
    return stmts


def grant_statements(catalog: str) -> list[str]:
    return [
        f"GRANT USE CATALOG ON CATALOG {catalog} TO `{ENGINEERS}`",
        f"GRANT USE CATALOG ON CATALOG {catalog} TO `{ANALYSTS}`",
        f"GRANT ALL PRIVILEGES ON SCHEMA {catalog}.bronze TO `{ENGINEERS}`",
        f"GRANT ALL PRIVILEGES ON SCHEMA {catalog}.silver TO `{ENGINEERS}`",
        f"GRANT ALL PRIVILEGES ON SCHEMA {catalog}.gold TO `{ENGINEERS}`",
        f"GRANT ALL PRIVILEGES ON SCHEMA {catalog}.quarantine TO `{ENGINEERS}`",
        f"GRANT READ VOLUME ON VOLUME {catalog}.landing.raw TO `{ENGINEERS}`",
        # Analysts: gold only. No bronze/silver/quarantine access at all.
        f"GRANT USE SCHEMA ON SCHEMA {catalog}.gold TO `{ANALYSTS}`",
        f"GRANT SELECT ON SCHEMA {catalog}.gold TO `{ANALYSTS}`",
        f"GRANT EXECUTE ON FUNCTION {catalog}.governance.mask_string TO `{ANALYSTS}`",
        f"GRANT EXECUTE ON FUNCTION {catalog}.governance.mask_date TO `{ANALYSTS}`",
    ]


def mask_statements(catalog: str, tables: list[PiiTable]) -> list[str]:
    stmts = []
    for t in tables:
        for col, dtype in t.columns.items():
            fn = "mask_date" if dtype.lower() == "date" else "mask_string"
            stmts.append(f"ALTER TABLE {catalog}.{t.layer}.{t.table} ALTER COLUMN {col} "
                         f"SET MASK {catalog}.governance.{fn}")
    return stmts
