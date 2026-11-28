"""Local end-to-end harness — runs the whole platform with no Azure resources.

    Azure component            Local stand-in
    -------------------------  ------------------------------------------------
    Neon Postgres (source)     throwaway PostgreSQL cluster (or $CARESYNC_PG_DSN)
    ADLS 'source' container    <work>/source/<object>/ files with real mtimes
    ADLS 'landing' container   <work>/landing/...
    Azure SQL control DB       SQLite, same tables and procedure semantics
    ADF PL_MASTER              LocalOrchestrator.run_master() — same control flow
    Databricks + Unity Catalog local Spark + real Delta tables via delta-rs

The Databricks code under test is the production package (databricks/src/
caresync) — the harness only replaces orchestration and storage endpoints.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import pathlib
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import traceback
import uuid
from dataclasses import dataclass

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "databricks" / "src"))
sys.path.insert(0, str(ROOT / "tools"))

from metadata import load_rules, load_tables  # noqa: E402

PG_BIN = pathlib.Path(os.environ.get("PG_BIN", "/usr/lib/postgresql/16/bin"))


def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.UTC).replace(tzinfo=None)


def parse_ts(value: str) -> dt.datetime:
    return dt.datetime.fromisoformat(value.replace("Z", "")).replace(tzinfo=None)


# =============================================================================
# Spark
# =============================================================================
def local_spark():
    from pyspark.sql import SparkSession

    return (SparkSession.builder.master("local[2]")
            .appName("caresync-local")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.ansi.enabled", "true")
            .config("spark.driver.memory", "2g")
            .getOrCreate())


# =============================================================================
# Postgres source
# =============================================================================
class LocalPostgres:
    """A disposable PostgreSQL cluster, or an existing one via $CARESYNC_PG_DSN."""

    def __init__(self, workdir: pathlib.Path, port: int = 54329):
        self.workdir = workdir
        self.port = port
        self.external_dsn = os.environ.get("CARESYNC_PG_DSN")
        # Own temp dir: the postgres OS user may not be able to traverse workdir
        # (e.g. pytest's per-user 0700 tmp) when the harness runs as root.
        self.datadir = pathlib.Path(tempfile.mkdtemp(prefix="caresync-pg-")) / "pgdata"
        self._started = False

    @property
    def dsn(self) -> str:
        return self.external_dsn or f"host=127.0.0.1 port={self.port} dbname=postgres user=postgres"

    def _as_pg(self, args: list[str]) -> list[str]:
        return ["runuser", "-u", "postgres", "--", *args] if os.geteuid() == 0 else args

    def start(self) -> None:
        if self.external_dsn:
            return
        self.datadir.mkdir(parents=True, exist_ok=True)
        if os.geteuid() == 0:
            shutil.chown(self.datadir.parent, "postgres")
            shutil.chown(self.datadir, "postgres")
        subprocess.run(self._as_pg([str(PG_BIN / "initdb"), "-D", str(self.datadir), "-A", "trust",
                                    "-U", "postgres", "--no-sync"]), check=True, capture_output=True)
        subprocess.run(self._as_pg([str(PG_BIN / "pg_ctl"), "-D", str(self.datadir), "-o",
                                    f"-p {self.port} -k /tmp -c fsync=off", "-l",
                                    str(self.datadir / "pg.log"), "-w", "start"]),
                       check=True, capture_output=True)
        self._started = True

    def stop(self) -> None:
        if self._started:
            subprocess.run(self._as_pg([str(PG_BIN / "pg_ctl"), "-D", str(self.datadir), "-m", "fast", "stop"]),
                           capture_output=True)
            shutil.rmtree(self.datadir.parent, ignore_errors=True)
            self._started = False

    def run_sql_file(self, path: pathlib.Path) -> None:
        import psycopg2

        with psycopg2.connect(self.dsn) as conn, conn.cursor() as cur:
            cur.execute(path.read_text())

    def execute(self, sql: str) -> None:
        import psycopg2

        with psycopg2.connect(self.dsn) as conn, conn.cursor() as cur:
            cur.execute(sql)

    def extract_to_parquet(self, query: str, target_dir: pathlib.Path) -> int:
        """Emulates the ADF Copy activity: Postgres query -> Parquet in landing."""
        import psycopg2
        import pyarrow as pa
        import pyarrow.parquet as pq

        with psycopg2.connect(self.dsn) as conn, conn.cursor() as cur:
            cur.execute(query)
            names = [d[0] for d in cur.description]
            rows = [dict(zip(names, r, strict=True)) for r in cur.fetchall()]
        if not rows:
            return 0  # ADF writes no file for an empty result with this sink config
        target_dir.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows), target_dir / "part-00000.snappy.parquet")
        return len(rows)


# =============================================================================
# Control DB (SQLite stand-in for Azure SQL ctrl schema + procedures)
# =============================================================================
class ControlDB:
    DDL = """
    CREATE TABLE table_config (table_id INTEGER PRIMARY KEY, table_name TEXT, stage TEXT, meta TEXT,
                               load_priority INT, is_active INT, source_system TEXT, depends_on TEXT);
    CREATE TABLE dq_rule (table_id INT, rule TEXT);
    CREATE TABLE watermark (table_id INTEGER PRIMARY KEY, watermark_value TEXT, last_run_id TEXT);
    CREATE TABLE pipeline_run (run_id TEXT PRIMARY KEY, status TEXT, start_time TEXT, end_time TEXT,
                               tables_total INT, tables_failed INT);
    CREATE TABLE audit_log (adf_run_id TEXT, table_id INT, stage TEXT, status TEXT, attempt INT DEFAULT 1,
                            rows_read INT, rows_inserted INT, rows_updated INT, rows_written INT,
                            rows_quarantined INT, watermark_from TEXT, watermark_to TEXT, result_json TEXT,
                            error_message TEXT, start_time TEXT, end_time TEXT,
                            PRIMARY KEY (adf_run_id, table_id, stage));
    CREATE TABLE dq_result (adf_run_id TEXT, table_id INT, rule_name TEXT, action TEXT, total_count INT,
                            failed_count INT, failed_pct REAL, passed INT);
    """

    def __init__(self, path: pathlib.Path):
        self.conn = sqlite3.connect(path)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(self.DDL)
        tables = load_tables()
        rules = load_rules(tables)
        for t in tables:
            meta = {k: v for k, v in t.__dict__.items()}
            self.conn.execute("INSERT INTO table_config VALUES (?,?,?,?,?,?,?,?)",
                              (t.table_id, t.table_name, t.stage, json.dumps(meta), t.load_priority,
                               int(t.is_active), t.source_system, ",".join(t.depends_on)))
        by_name = {t.table_name: t.table_id for t in tables}
        for r in rules:
            if r.is_active:
                self.conn.execute("INSERT INTO dq_rule VALUES (?,?)", (by_name[r.table_name], json.dumps({
                    "rule_id": r.rule_id, "rule_name": r.rule_name, "rule_type": r.rule_type,
                    "column_name": r.column_name, "rule_params": r.rule_params, "action": r.action,
                    "threshold_pct": r.threshold_pct})))
        self.conn.commit()

    def q(self, sql, *args):
        return [dict(r) for r in self.conn.execute(sql, args).fetchall()]

    # ---- usp_start_pipeline_run
    def start_pipeline_run(self, run_id: str) -> dict:
        now = utcnow()
        self.conn.execute("INSERT OR REPLACE INTO pipeline_run (run_id, status, start_time) VALUES (?,?,?)",
                          (run_id, "RUNNING", now.isoformat()))
        self.conn.commit()
        return {"run_id": run_id, "run_date": now.date().isoformat(), "window_end": now.isoformat() + "Z"}

    # ---- usp_get_tables_to_run
    def get_tables_to_run(self, run_id: str, stage: str) -> list[dict]:
        if stage == "SILVER_TO_GOLD":
            failed = {r["table_name"] for r in self.q(
                "SELECT c.table_name FROM audit_log a JOIN table_config c USING (table_id) "
                "WHERE a.adf_run_id=? AND a.stage='SOURCE_TO_SILVER' AND a.status='FAILED'", run_id)}
            for g in self.q("SELECT * FROM table_config WHERE stage='SILVER_TO_GOLD' AND is_active=1"):
                bad = sorted(set(g["depends_on"].split(",")) & failed)
                if bad:
                    self.conn.execute(
                        "INSERT OR REPLACE INTO audit_log (adf_run_id, table_id, stage, status, end_time, "
                        "error_message) VALUES (?,?,?,?,?,?)",
                        (run_id, g["table_id"], stage, "SKIPPED", utcnow().isoformat(),
                         "Upstream failed: " + ",".join(bad)))
            self.conn.commit()
        return self.q(
            "SELECT table_id, table_name, source_system FROM table_config c WHERE is_active=1 AND stage=? "
            "AND NOT EXISTS (SELECT 1 FROM audit_log a WHERE a.adf_run_id=? AND a.table_id=c.table_id "
            "AND a.stage=? AND a.status='SKIPPED') ORDER BY load_priority, table_id", stage, run_id, stage)

    # ---- usp_start_table_run
    def start_table_run(self, run_id: str, table_id: int, stage: str) -> dict:
        existing = self.q("SELECT attempt FROM audit_log WHERE adf_run_id=? AND table_id=? AND stage=?",
                          run_id, table_id, stage)
        attempt = existing[0]["attempt"] + 1 if existing else 1
        wm = self.q("SELECT watermark_value FROM watermark WHERE table_id=?", table_id)
        watermark_from = wm[0]["watermark_value"] if wm else "1900-01-01T00:00:00"
        self.conn.execute(
            "INSERT OR REPLACE INTO audit_log (adf_run_id, table_id, stage, status, attempt, watermark_from, "
            "start_time) VALUES (?,?,?,?,?,?,?)",
            (run_id, table_id, stage, "IN_PROGRESS", attempt, watermark_from, utcnow().isoformat()))
        self.conn.commit()

        run = self.q("SELECT start_time FROM pipeline_run WHERE run_id=?", run_id)
        start = parse_ts(run[0]["start_time"]) if run else utcnow()
        window_end = start.isoformat() + "Z"
        t = json.loads(self.q("SELECT meta FROM table_config WHERE table_id=?", table_id)[0]["meta"])
        rules = [json.loads(r["rule"]) for r in self.q("SELECT rule FROM dq_rule WHERE table_id=?", table_id)]
        landing_folder = f"{t['source_system']}/{t['table_name']}/run_date={start.date()}/run_id={run_id}"
        extract_query = None
        if t["source_system"] == "neon_postgres":
            extract_query = f"SELECT * FROM {t['source_schema_name']}.{t['source_object']}"
            if t["watermark_type"] == "COLUMN":
                extract_query += f" WHERE {t['watermark_column']} >= '{watermark_from}'"
        config = {
            "table_id": t["table_id"], "table_name": t["table_name"], "stage": t["stage"],
            "source_system": t["source_system"], "source_object": t["source_object"],
            "source_file_format": t["source_file_format"], "load_type": t["load_type"],
            "watermark_type": t["watermark_type"], "watermark_column": t["watermark_column"],
            "merge_keys": ",".join(t["merge_keys"]) or None, "dedupe_order_by": t["dedupe_order_by"],
            "scd2_effective_column": t["scd2_effective_column"], "schema_hints": t["schema_hints"],
            "allow_schema_evolution": t["allow_schema_evolution"],
            "cluster_by": ",".join(t["cluster_by"]) or None, "pii_columns": ",".join(t["pii_columns"]) or None,
            "depends_on": ",".join(t["depends_on"]) or None, "description": t["description"],
            "watermark_from": watermark_from, "window_end": window_end, "run_id": run_id,
            "landing_folder": landing_folder, "dq_rules": rules,
        }
        return {"table_id": table_id, "table_name": t["table_name"], "source_system": t["source_system"],
                "source_object": t["source_object"], "watermark_type": t["watermark_type"],
                "watermark_from": watermark_from, "window_end": window_end, "landing_folder": landing_folder,
                "extract_query": extract_query, "config_json": json.dumps(config)}

    # ---- usp_end_table_run
    def end_table_run(self, run_id, table_id, stage, status, result_json=None, error_message=None):
        result = json.loads(result_json) if result_json else {}
        final = ("NO_DATA" if status == "SUCCESS" and result.get("status") == "NO_DATA"
                 else "SUCCESS" if status == "SUCCESS" else "FAILED")
        new_wm = result.get("new_watermark")
        self.conn.execute(
            "UPDATE audit_log SET status=?, end_time=?, rows_read=?, rows_inserted=?, rows_updated=?, "
            "rows_written=?, rows_quarantined=?, watermark_to=?, result_json=?, error_message=? "
            "WHERE adf_run_id=? AND table_id=? AND stage=?",
            (final, utcnow().isoformat(), result.get("rows_read"), result.get("rows_inserted"),
             result.get("rows_updated"), result.get("rows_written"), result.get("rows_quarantined"),
             new_wm if final in ("SUCCESS", "NO_DATA") else None, result_json,
             (error_message or "")[:4000] or None, run_id, table_id, stage))
        for d in result.get("dq_results", []):
            self.conn.execute("INSERT INTO dq_result VALUES (?,?,?,?,?,?,?,?)",
                              (run_id, table_id, d["rule_name"], d["action"], d["total_count"],
                               d["failed_count"], d["failed_pct"], int(d["passed"])))
        if final in ("SUCCESS", "NO_DATA") and new_wm:
            cur = self.q("SELECT watermark_value FROM watermark WHERE table_id=?", table_id)
            if not cur or parse_ts(new_wm) > parse_ts(cur[0]["watermark_value"]):  # monotonic
                self.conn.execute("INSERT OR REPLACE INTO watermark VALUES (?,?,?)", (table_id, new_wm, run_id))
        self.conn.commit()

    # ---- usp_end_pipeline_run
    def end_pipeline_run(self, run_id: str) -> dict:
        self.conn.execute("UPDATE audit_log SET status='FAILED', error_message=COALESCE(error_message,"
                          "'Run ended while table was IN_PROGRESS') WHERE adf_run_id=? AND status='IN_PROGRESS'",
                          (run_id,))
        rows = self.q("SELECT status FROM audit_log WHERE adf_run_id=?", run_id)
        total = len(rows)
        failed = sum(r["status"] == "FAILED" for r in rows)
        skipped = sum(r["status"] == "SKIPPED" for r in rows)
        status = ("FAILED" if total == 0 or failed + skipped >= total
                  else "SUCCESS" if failed == 0 and skipped == 0 else "PARTIAL")
        self.conn.execute("UPDATE pipeline_run SET status=?, end_time=?, tables_total=?, tables_failed=? "
                          "WHERE run_id=?", (status, utcnow().isoformat(), total, failed + skipped, run_id))
        self.conn.commit()
        return {"run_id": run_id, "status": status, "tables_total": total, "tables_failed": failed + skipped}

    # ---- usp_get_run_summary
    def run_summary(self, run_id: str) -> list[dict]:
        return self.q(
            "SELECT c.table_name, a.stage, a.status, a.attempt, a.rows_read, a.rows_inserted, a.rows_updated, "
            "a.rows_quarantined, a.watermark_from, a.watermark_to, a.error_message, "
            "(SELECT COUNT(*) FROM dq_result d WHERE d.adf_run_id=a.adf_run_id AND d.table_id=a.table_id "
            " AND d.passed=0) AS dq_rules_failed "
            "FROM audit_log a JOIN table_config c USING (table_id) WHERE a.adf_run_id=? "
            "ORDER BY CASE a.stage WHEN 'SOURCE_TO_SILVER' THEN 1 ELSE 2 END, c.load_priority, c.table_name",
            run_id)

    def watermark(self, table_name: str) -> str | None:
        r = self.q("SELECT w.watermark_value FROM watermark w JOIN table_config c USING (table_id) "
                   "WHERE c.table_name=? AND c.stage='SOURCE_TO_SILVER'", table_name)
        return r[0]["watermark_value"] if r else None


# =============================================================================
# Orchestrator — mirrors adf/pipeline/PL_MASTER and its children
# =============================================================================
@dataclass
class RunReport:
    run_id: str
    status: str
    summary: list[dict]
    email_html: pathlib.Path


class LocalOrchestrator:
    def __init__(self, workdir: pathlib.Path | None = None, spark=None):
        from caresync.stores import DeltaRsStore

        self.workdir = pathlib.Path(workdir or tempfile.mkdtemp(prefix="caresync-"))
        self.workdir.mkdir(parents=True, exist_ok=True)
        self.source_dir = self.workdir / "source"
        self.landing_dir = self.workdir / "landing"
        self.lake_dir = self.workdir / "lake"
        self.out_dir = self.workdir / "out"
        for d in (self.source_dir, self.landing_dir, self.lake_dir, self.out_dir):
            d.mkdir(parents=True, exist_ok=True)
        self.pg = LocalPostgres(self.workdir)
        self.ctrl = ControlDB(self.workdir / "control.db")
        self.spark = spark or local_spark()
        self.store = DeltaRsStore(self.spark, "caresync_local", self.lake_dir)
        self.sql_dir = ROOT / "databricks" / "sql"

    # ---------------------------------------------------------------- setup
    def bootstrap(self) -> None:
        """Source DB + reference data (the Databricks 'bootstrap' job)."""
        from caresync.jobs import run_reference

        self.pg.start()
        self.pg.run_sql_file(ROOT / "sql" / "source" / "postgres" / "create_source_tables.sql")
        run_reference(self.spark, self.store, self.sql_dir / "reference" / "calendar.sql", "calendar")

    def drop_file(self, src: pathlib.Path, source_object: str, name: str | None = None,
                  modified: dt.datetime | None = None) -> pathlib.Path:
        """A partner drops a file into the ADLS 'source' container."""
        target = self.source_dir / source_object / (name or src.name)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(src, target)
        ts = (modified or utcnow()).replace(tzinfo=dt.UTC).timestamp()
        os.utime(target, (ts, ts))
        return target

    def close(self) -> None:
        self.pg.stop()

    # ---------------------------------------------------------------- copy activities
    def _copy_postgres(self, run: dict) -> None:
        self.pg.extract_to_parquet(run["extract_query"], self.landing_dir / run["landing_folder"])

    def _copy_files(self, run: dict) -> None:
        """ADF Binary Copy with modifiedDatetimeStart/End = (watermark, window_end]."""
        src = self.source_dir / run["source_object"]
        start, end = parse_ts(run["watermark_from"]), parse_ts(run["window_end"])
        dest = self.landing_dir / run["landing_folder"]
        for f in sorted(src.glob("*")) if src.exists() else []:
            mtime = dt.datetime.fromtimestamp(f.stat().st_mtime, dt.UTC).replace(tzinfo=None)
            if start <= mtime < end:  # ADF: start inclusive, end exclusive
                dest.mkdir(parents=True, exist_ok=True)
                shutil.copy2(f, dest / f.name)

    # ---------------------------------------------------------------- PL_SOURCE_TO_SILVER
    def _source_to_silver(self, run_id: str, table: dict) -> None:
        from caresync.jobs import run_source_to_silver, to_exit_value

        stage = "SOURCE_TO_SILVER"
        run = self.ctrl.start_table_run(run_id, table["table_id"], stage)
        try:
            if run["source_system"] == "neon_postgres":
                self._copy_postgres(run)
            else:
                self._copy_files(run)
            result = run_source_to_silver(self.spark, self.store, str(self.landing_dir), run["config_json"])
            self.ctrl.end_table_run(run_id, table["table_id"], stage, "SUCCESS", to_exit_value(result))
        except Exception as exc:  # ADF: notebook activity 'Failed' path
            payload = getattr(exc, "results", None)
            result_json = json.dumps({"status": "FAILED", "dq_results": payload}) if payload else None
            self.ctrl.end_table_run(run_id, table["table_id"], stage, "FAILED", result_json,
                                    f"{type(exc).__name__}: {exc}\n{traceback.format_exc(limit=3)}")

    # ---------------------------------------------------------------- PL_SILVER_TO_GOLD
    def _silver_to_gold(self, run_id: str, table: dict) -> None:
        from caresync.jobs import run_silver_to_gold, to_exit_value

        stage = "SILVER_TO_GOLD"
        run = self.ctrl.start_table_run(run_id, table["table_id"], stage)
        try:
            result = run_silver_to_gold(self.spark, self.store, self.sql_dir / "gold", run["config_json"])
            self.ctrl.end_table_run(run_id, table["table_id"], stage, "SUCCESS", to_exit_value(result))
        except Exception as exc:
            self.ctrl.end_table_run(run_id, table["table_id"], stage, "FAILED", None,
                                    f"{type(exc).__name__}: {exc}")

    # ---------------------------------------------------------------- PL_MASTER
    def run_master(self, run_id: str | None = None) -> RunReport:
        run_id = run_id or str(uuid.uuid4())
        self.ctrl.start_pipeline_run(run_id)
        time.sleep(0.01)
        for t in self.ctrl.get_tables_to_run(run_id, "SOURCE_TO_SILVER"):
            self._source_to_silver(run_id, t)
        for t in self.ctrl.get_tables_to_run(run_id, "SILVER_TO_GOLD"):
            self._silver_to_gold(run_id, t)
        status = self.ctrl.end_pipeline_run(run_id)
        summary = self.ctrl.run_summary(run_id)
        email = self._render_email(run_id, status, summary)  # PL_SEND_EMAIL runs on success AND failure
        return RunReport(run_id, status["status"], summary, email)

    def _render_email(self, run_id: str, status: dict, summary: list[dict]) -> pathlib.Path:
        cols = ["table_name", "stage", "status", "rows_read", "rows_inserted", "rows_updated",
                "rows_quarantined", "dq_rules_failed", "watermark_to", "error_message"]
        rows = "".join(
            "<tr>" + "".join(f"<td>{'' if r.get(c) is None else str(r.get(c)).splitlines()[0][:160]}</td>"
                             for c in cols) + "</tr>" for r in summary)
        html = (f"<h3>LOCAL | {status['status']} | CARESYNC | MASTER RUN</h3><p>run_id {run_id}</p>"
                f"<table border=1 cellpadding=4><tr>{''.join(f'<th>{c}</th>' for c in cols)}</tr>{rows}</table>")
        path = self.out_dir / f"run_report_{run_id}.html"
        path.write_text(html)
        return path

    # ---------------------------------------------------------------- inspection helpers
    def table(self, layer: str, name: str):
        return self.store.read(layer, name)
