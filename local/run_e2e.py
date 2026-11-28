"""Run the full CareSync scenario locally (no Azure needed).

    python local/run_e2e.py [--workdir /tmp/caresync-e2e] [--keep]

Run 1  initial load            Postgres seed + first partner files
Run 2  incremental             run_incremental_load.sql + second partner drop
Run 3  incremental + bad data  run_incremental_load_round_2.sql + messy lab file
Run 4  nothing changed         proves idempotency (no new versions, no dupes)
"""

from __future__ import annotations

import argparse
import datetime as dt
import pathlib
import shutil
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from harness import ROOT, LocalOrchestrator, utcnow  # noqa: E402

DATA = ROOT / "data" / "sample"
PG = ROOT / "sql" / "source" / "postgres"


def scenario(orc: LocalOrchestrator, verbose: bool = True):
    """Execute the 4-run scenario and return the reports."""
    reports = []
    t0 = utcnow() - dt.timedelta(minutes=10)

    # ---- run 1: initial
    orc.drop_file(DATA / "initial" / "lab_results_2026_09_14_1329.csv", "lab_results", modified=t0)
    orc.drop_file(DATA / "initial" / "insurance_providers.csv", "insurance_providers", modified=t0)
    reports.append(orc.run_master())

    # ---- run 2: incremental
    orc.pg.run_sql_file(PG / "run_incremental_load.sql")
    orc.drop_file(DATA / "incremental" / "lab_results_2026_09_14_1440.csv", "lab_results")
    orc.drop_file(DATA / "incremental" / "insurance_providers.csv", "insurance_providers")
    reports.append(orc.run_master())

    # ---- run 3: incremental + messy partner file
    orc.pg.run_sql_file(PG / "run_incremental_load_round_2.sql")
    orc.drop_file(DATA / "incremental_round_2" / "lab_results_2026_09_15_0900.csv", "lab_results")
    reports.append(orc.run_master())

    # ---- run 4: no source changes at all
    reports.append(orc.run_master())

    if verbose:
        for i, r in enumerate(reports, 1):
            print(f"\n=== RUN {i}: {r.status}  ({r.run_id})")
            print(f"{'table':24} {'stage':17} {'status':8} {'read':>6} {'ins':>6} {'upd':>5} {'quar':>5} {'dq!':>4}")
            for s in r.summary:
                print(f"{s['table_name']:24} {s['stage']:17} {s['status']:8} {s['rows_read'] or 0:>6} "
                      f"{s['rows_inserted'] or 0:>6} {s['rows_updated'] or 0:>5} {s['rows_quarantined'] or 0:>5} "
                      f"{s['dq_rules_failed'] or 0:>4}"
                      + (f"   ERROR: {s['error_message'].splitlines()[0][:120]}" if s["error_message"] else ""))
            print(f"report: {r.email_html}")
    return reports


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workdir", default="/tmp/caresync-e2e")
    ap.add_argument("--keep", action="store_true", help="keep the work dir (Delta tables, landing, control.db)")
    args = ap.parse_args()
    work = pathlib.Path(args.workdir)
    if work.exists():
        shutil.rmtree(work)
    orc = LocalOrchestrator(work)
    try:
        orc.bootstrap()
        reports = scenario(orc)
        print("\nsilver.patients versions:",
              orc.table("silver", "patients").groupBy("is_current").count().collect())
        print("watermarks:", {t: orc.ctrl.watermark(t) for t in
                              ("hospitals", "doctors", "patients", "lab_results", "insurance_providers")})
        return 0 if all(r.status == "SUCCESS" for r in reports) else 1
    finally:
        orc.close()
        if not args.keep:
            shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
