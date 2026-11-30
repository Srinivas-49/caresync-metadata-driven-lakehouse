from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import pathlib
import platform
import shutil
import sys
import tempfile
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from harness import ROOT, LocalOrchestrator, local_spark
from metadata import load_rules, load_tables

OUT_MD = ROOT / "docs" / "benchmarks.md"
OUT_JSON = ROOT / "docs" / "benchmarks.json"


def contract(table: str, run_id: str, landing_folder: str, **over) -> dict:
    tables = load_tables()
    rules = load_rules(tables)
    t = next(x for x in tables if x.table_name == table and x.stage == "SOURCE_TO_SILVER")
    c = {
        "table_id": t.table_id, "table_name": t.table_name, "stage": t.stage, "load_type": t.load_type,
        "source_system": t.source_system, "source_object": t.source_object,
        "source_file_format": t.source_file_format, "watermark_type": t.watermark_type,
        "watermark_column": t.watermark_column, "merge_keys": ",".join(t.merge_keys),
        "dedupe_order_by": t.dedupe_order_by, "scd2_effective_column": t.scd2_effective_column,
        "schema_hints": t.schema_hints, "allow_schema_evolution": t.allow_schema_evolution,
        "run_id": run_id, "landing_folder": landing_folder, "window_end": "2026-11-28T05:00:00Z",
        "dq_rules": [{"rule_name": r.rule_name, "rule_type": r.rule_type, "column_name": r.column_name,
                      "rule_params": r.rule_params, "action": r.action, "threshold_pct": r.threshold_pct}
                     for r in rules if r.table_name == table],
    }
    c.update(over)
    return c


def gen_labs(spark, path: str, start: int, n: int, version: int = 0, dirty_pct: float = 0.0,
             dupe_pct: float = 0.0) -> None:
    from pyspark.sql import functions as F

    tests = F.array(*[F.lit(x) for x in ["HbA1c", "Lipid Panel", "Thyroid Panel", "Complete Blood Count",
                                         "Basic Metabolic Panel"]])
    status = F.array(F.lit("Normal"), F.lit("Abnormal"), F.lit("Critical"))
    df = (spark.range(start, start + n).withColumnRenamed("id", "lab_result_id")
          .withColumn("patient_id", (F.col("lab_result_id") % 5000 + 1))
          .withColumn("hospital_id", (F.col("lab_result_id") % 50 + 1))
          .withColumn("doctor_id", (F.col("lab_result_id") % 500 + 1))
          .withColumn("test_name", F.element_at(tests, (F.col("lab_result_id") % 5 + 1).cast("int")))
          .withColumn("test_date", F.date_add(F.lit("2025-01-01").cast("date"),
                                              (F.col("lab_result_id") % 600).cast("int")))
          .withColumn("result_value", F.format_number((F.col("lab_result_id") % 2000) / 10 + version, 2))
          .withColumn("result_unit", F.lit("mg/dL"))
          .withColumn("result_status", F.element_at(status, (F.col("lab_result_id") % 3 + 1).cast("int")))
          .withColumn("reported_at", F.date_format(
              F.timestamp_seconds(F.lit(1767225600 + version * 86400) + F.col("lab_result_id") % 86400),
              "yyyy-MM-dd'T'HH:mm:ss")))
    if dirty_pct:
        bad = F.rand(7) < dirty_pct
        df = (df.withColumn("result_status", F.when(bad & (F.rand(8) < 0.5), F.lit("Pending"))
                            .otherwise(F.col("result_status")))
                .withColumn("result_value", F.when(bad & (F.rand(9) >= 0.5), F.lit("N/A"))
                            .otherwise(F.col("result_value"))))
    if dupe_pct:
        df = df.unionByName(df.where(F.rand(11) < dupe_pct))
    df = df.withColumn("result_value", F.col("result_value").cast("string")).select(
        *[F.col(c).cast("string") for c in df.columns])
    df.coalesce(4).write.mode("overwrite").option("header", "true").csv(path)


def gen_patients(spark, path: str, n: int, changed_pct: float = 0.0, version: int = 0) -> None:
    from pyspark.sql import functions as F

    cities = F.array(*[F.lit(c) for c in ["Austin", "Dallas", "Leeds", "York", "Bristol", "Glasgow"]])
    df = (spark.range(1, n + 1).withColumnRenamed("id", "patient_id")
          .withColumn("first_name", F.concat(F.lit("First"), F.col("patient_id").cast("string")))
          .withColumn("last_name", F.concat(F.lit("Last"), F.col("patient_id").cast("string")))
          .withColumn("date_of_birth", F.date_add(F.lit("1950-01-01").cast("date"),
                                                  (F.col("patient_id") % 25000).cast("int")))
          .withColumn("gender", F.when(F.col("patient_id") % 2 == 0, "F").otherwise("M"))
          .withColumn("city", F.element_at(cities, (F.col("patient_id") % 6 + 1).cast("int")))
          .withColumn("state", F.lit("TX"))
          .withColumn("registered_hospital_id", (F.col("patient_id") % 50 + 1).cast("int"))
          .withColumn("insurance_provider_id", (F.col("patient_id") % 25 + 1).cast("int"))
          .withColumn("created_at", F.lit("2026-01-01 00:00:00").cast("timestamp"))
          .withColumn("updated_at", F.lit(f"2026-0{1 + version}-01 00:00:00").cast("timestamp")))
    if changed_pct:
        changed = (F.col("patient_id") % int(round(1 / changed_pct))) == 0
        df = df.where(changed).withColumn("city", F.lit("Manchester"))
    df.coalesce(4).write.mode("overwrite").parquet(path)


def timed(fn):
    t0 = time.perf_counter()
    res = fn()
    return res, round(time.perf_counter() - t0, 2)


def bench_labs(spark, n: int, root: pathlib.Path) -> dict:
    from caresync.jobs import run_source_to_silver
    from caresync.stores import DeltaRsStore

    store = DeltaRsStore(spark, "bench", root / "lake")
    landing = root / "landing"

    def run(batch: str, gen):
        folder = f"adls_csv/lab_results/run_id={batch}"
        gen(str(landing / folder))
        return timed(lambda: run_source_to_silver(spark, store, str(landing),
                                                  contract("lab_results", batch, folder)))

    r1, t1 = run("init", lambda p: gen_labs(spark, p, 1, n))
    inc_upd, inc_new = int(n * 0.10), int(n * 0.05)

    def gen_inc(p):
        tmp_a, tmp_b = p + "_a", p + "_b"
        gen_labs(spark, tmp_a, 1, inc_upd, version=1, dirty_pct=0.01, dupe_pct=0.005)
        gen_labs(spark, tmp_b, n + 1, inc_new, version=1, dirty_pct=0.01)
        df = spark.read.option("header", "true").csv([tmp_a, tmp_b])
        df.coalesce(4).write.mode("overwrite").option("header", "true").csv(p)
        shutil.rmtree(tmp_a)
        shutil.rmtree(tmp_b)

    r2, t2 = run("inc1", gen_inc)
    shutil.copytree(landing / "adls_csv/lab_results/run_id=inc1", landing / "adls_csv/lab_results/run_id=replay")
    r3, t3 = timed(lambda: run_source_to_silver(
        spark, store, str(landing), contract("lab_results", "replay", "adls_csv/lab_results/run_id=replay")))
    final = store.read("silver", "lab_results")
    total, distinct = final.count(), final.select("lab_result_id").distinct().count()
    return {
        "rows": n,
        "initial": {"seconds": t1, "rows_read": r1["rows_read"], "inserted": r1["rows_inserted"],
                    "rows_per_sec": int(r1["rows_read"] / t1)},
        "incremental": {"seconds": t2, "rows_read": r2["rows_read"], "inserted": r2["rows_inserted"],
                        "updated": r2["rows_updated"], "quarantined": r2["rows_quarantined"],
                        "duplicates_dropped": r2["duplicates_dropped"],
                        "rows_per_sec": int(r2["rows_read"] / t2)},
        "replay": {"seconds": t3, "rows_read": r3["rows_read"], "inserted": r3["rows_inserted"],
                   "updated": r3["rows_updated"]},
        "silver_rows": total, "silver_distinct_keys": distinct,
    }


def bench_patients(spark, n: int, root: pathlib.Path) -> dict:
    from caresync.jobs import run_source_to_silver
    from caresync.stores import DeltaRsStore

    store = DeltaRsStore(spark, "bench", root / "lake")
    landing = root / "landing"

    def run(batch, gen):
        folder = f"neon_postgres/patients/run_id={batch}"
        gen(str(landing / folder))
        return timed(lambda: run_source_to_silver(
            spark, store, str(landing), contract("patients", batch, folder, source_file_format="parquet")))

    r1, t1 = run("init", lambda p: gen_patients(spark, p, n))
    r2, t2 = run("chg", lambda p: gen_patients(spark, p, n, changed_pct=0.05, version=1))
    shutil.copytree(landing / "neon_postgres/patients/run_id=chg", landing / "neon_postgres/patients/run_id=rep")
    r3, t3 = timed(lambda: run_source_to_silver(
        spark, store, str(landing),
        contract("patients", "rep", "neon_postgres/patients/run_id=rep", source_file_format="parquet")))
    p = store.read("silver", "patients")
    multi_current = p.where("is_current").groupBy("patient_id").count().where("count > 1").count()
    return {
        "rows": n,
        "initial": {"seconds": t1, "inserted": r1["rows_inserted"], "rows_per_sec": int(r1["rows_read"] / t1)},
        "changes": {"seconds": t2, "rows_read": r2["rows_read"], "new_versions": r2["rows_inserted"],
                    "expired": r2["rows_updated"]},
        "replay": {"seconds": t3, "inserted": r3["rows_inserted"], "updated": r3["rows_updated"]},
        "total_versions": p.count(), "keys_with_multiple_current_rows": multi_current,
    }


def bench_scenario(spark, root: pathlib.Path) -> list[dict]:
    from run_e2e import scenario

    orc = LocalOrchestrator(root / "scenario", spark=spark)
    try:
        orc.bootstrap()
        t0 = time.perf_counter()
        reports = scenario(orc, verbose=False)
        total = time.perf_counter() - t0
        out = []
        for i, r in enumerate(reports, 1):
            rows = orc.ctrl.q("SELECT start_time, end_time FROM pipeline_run WHERE run_id=?", r.run_id)[0]
            secs = (dt.datetime.fromisoformat(rows["end_time"]) - dt.datetime.fromisoformat(rows["start_time"]))
            out.append({"run": i, "status": r.status, "seconds": round(secs.total_seconds(), 1),
                        "tables": len(r.summary)})
        return out + [{"run": "total", "seconds": round(total, 1)}]
    finally:
        orc.close()


def environment(spark) -> dict:
    import deltalake
    import pyspark

    mem = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 1024**3
    return {"cpus": os.cpu_count(), "ram_gb": round(mem, 1), "python": platform.python_version(),
            "spark": pyspark.__version__, "deltalake": deltalake.__version__,
            "spark_master": spark.sparkContext.master, "date": dt.date.today().isoformat()}


def render(results: dict) -> str:
    env = results["environment"]
    lines = [
        "# Benchmarks",
        "",
        "Generated by `python local/benchmark.py`. All figures are measured.",
        "",
        f"**Environment:** {env['cpus']} vCPU, {env['ram_gb']} GB RAM, Spark {env['spark']} "
        f"(`{env['spark_master']}`), delta-rs {env['deltalake']}, Python {env['python']}, run {env['date']}.",
        "",
        "> These runs use a single small machine with Spark in local mode and delta-rs as the Delta",
        "> writer. They prove correctness and idempotency at volume and show relative step costs;",
        "> they are **not** a forecast of Databricks cluster throughput (which scales with workers).",
        "> The first measurement in a session includes JVM and Spark warm-up. Local runs collect each",
        "> batch to the driver for the delta-rs writer, which bounds the local test size by driver",
        "> memory; on Databricks, Delta writes are distributed and this limit does not apply.",
        "",
        "## A. lab_results: partner CSV, MERGE on `lab_result_id`",
        "",
        "| Rows in table | Initial load | Throughput | Incremental batch (10% corrected + 5% new + 1% dirty + dupes) "
        "| Updated | Inserted | Quarantined | Dupes dropped | Replay of same batch | Silver rows = distinct keys |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|---:|:-:|",
    ]
    for b in results["lab_results"]:
        i, inc, rep = b["initial"], b["incremental"], b["replay"]
        ok = "yes" if b["silver_rows"] == b["silver_distinct_keys"] else "NO"
        written = rep["inserted"] + rep["updated"]
        lines.append(
            f"| {b['rows']:,} | {i['seconds']} s | {i['rows_per_sec']:,} rows/s | {inc['seconds']} s "
            f"({inc['rows_read']:,} rows) | {inc['updated']:,} | {inc['inserted']:,} | {inc['quarantined']:,} "
            f"| {inc['duplicates_dropped']:,} | {rep['seconds']} s, {written} rows written "
            f"| {ok} {b['silver_rows']:,} |")
    lines += [
        "",
        "## B. patients: SCD Type 2 (single staged MERGE)",
        "",
        "| Patients | Initial load | 5% changed: time | New versions | Expired | Replay | "
        "Total versions | Keys with >1 current row |",
        "|---:|---:|---:|---:|---:|---:|---:|:-:|",
    ]
    for b in results["patients"]:
        lines.append(
            f"| {b['rows']:,} | {b['initial']['seconds']} s | {b['changes']['seconds']} s | "
            f"{b['changes']['new_versions']:,} | {b['changes']['expired']:,} | {b['replay']['seconds']} s, "
            f"{b['replay']['inserted'] + b['replay']['updated']} rows written | {b['total_versions']:,} | "
            f"{b['keys_with_multiple_current_rows']} |")
    lines += [
        "",
        "## C. Functional scenario: full PL_MASTER flow (5 silver + 3 gold tables per run)",
        "",
        "| Run | Scenario | Status | Wall time |",
        "|:-:|---|:-:|---:|",
    ]
    names = {1: "initial load (13.8k source rows)", 2: "incremental", 3: "incremental + defective partner file",
             4: "no changes (idempotency)"}
    for s in results["scenario"]:
        if s["run"] == "total":
            lines.append(f"| | **total, 4 runs** | | **{s['seconds']} s** |")
        else:
            lines.append(f"| {s['run']} | {names.get(s['run'], '')} | {s['status']} | {s['seconds']} s |")
    lines += ["", "Raw results: [`benchmarks.json`](benchmarks.json)", ""]
    return "\n".join(lines)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes", default="100000,500000,1000000")
    ap.add_argument("--skip-scenario", action="store_true", help="skip the PostgreSQL-backed PL_MASTER scenario")
    ap.add_argument("--out-json", default=None, help="write results here instead of docs/benchmarks.json")
    args = ap.parse_args()
    out_json = pathlib.Path(args.out_json) if args.out_json else OUT_JSON
    sizes = [int(s) for s in args.sizes.split(",")]
    spark = local_spark()
    spark.sparkContext.setLogLevel("ERROR")
    results = {"environment": environment(spark), "lab_results": [], "patients": []}
    for n in sizes:
        root = pathlib.Path(tempfile.mkdtemp(prefix=f"bench-{n}-"))
        try:
            print(f"lab_results {n:,} ...", flush=True)
            results["lab_results"].append(bench_labs(spark, n, root / "labs"))
            print(json.dumps(results["lab_results"][-1]), flush=True)
            print(f"patients {n // 5:,} ...", flush=True)
            results["patients"].append(bench_patients(spark, n // 5, root / "pat"))
            print(json.dumps(results["patients"][-1]), flush=True)
            out_json.write_text(json.dumps(results, indent=2))
        finally:
            shutil.rmtree(root, ignore_errors=True)
    if not args.skip_scenario:
        root = pathlib.Path(tempfile.mkdtemp(prefix="bench-scn-"))
        try:
            print("scenario ...", flush=True)
            results["scenario"] = bench_scenario(spark, root)
        finally:
            shutil.rmtree(root, ignore_errors=True)
    out_json.write_text(json.dumps(results, indent=2))
    if args.out_json:
        print(json.dumps(results, indent=2))
        return 0
    OUT_MD.write_text(render(results))
    print(OUT_MD.read_text())
    return 0


def rerender() -> None:
    OUT_MD.write_text(render(json.loads(OUT_JSON.read_text())))


if __name__ == "__main__":
    if "--render-only" in sys.argv:
        rerender()
        raise SystemExit(0)
    raise SystemExit(main())
