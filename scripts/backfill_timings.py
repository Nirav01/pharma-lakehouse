"""Summarise Airflow backfill timings from the metadata database.

Usage:
    python scripts/backfill_timings.py
    python scripts/backfill_timings.py --dag faers_quarterly

Reads task instance durations straight out of Airflow's own database rather
than scraping the backfill's stdout, so the numbers come from the same place
the UI reads them and can be regenerated at any time.

Retry waiting is excluded deliberately. A task that failed and sat in a
five-minute `retry_delay` inflates the DagRun's wall clock by five minutes of
doing nothing, which says something about my retry configuration and nothing
about how long the pipeline takes. Both figures are printed, separately, and
labelled.

This is deliberately a read-only script against Airflow's SQLite database. It
does not use the Airflow Python API, because importing Airflow pulls its whole
dependency tree into the lakehouse virtualenv, which is exactly what keeping
them in separate venvs was meant to avoid.
"""
from __future__ import annotations

import argparse
import os
import sqlite3
import sys
from pathlib import Path

AIRFLOW_DB = Path(os.environ.get(
    "AIRFLOW_HOME", str(Path.home() / "pharma-data" / "airflow"))) / "airflow.db"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dag", default="faers_quarterly")
    ap.add_argument("--db", default=str(AIRFLOW_DB))
    args = ap.parse_args()

    if not Path(args.db).exists():
        print(f"no Airflow database at {args.db}", file=sys.stderr)
        return 1

    con = sqlite3.connect(args.db)

    runs = list(con.execute(
        """SELECT run_id, state,
                  CAST((julianday(end_date)-julianday(start_date))*86400 AS INT)
           FROM dag_run WHERE dag_id = ? AND run_type = 'backfill'
           ORDER BY execution_date""",
        (args.dag,)))
    if not runs:
        print(f"no backfill runs recorded for {args.dag}", file=sys.stderr)
        return 1

    print(f"backfill runs for {args.dag}")
    print()

    grand_task_seconds = 0
    for run_id, state, wall in runs:
        tasks = list(con.execute(
            """SELECT task_id, state, try_number,
                      CAST((julianday(end_date)-julianday(start_date))*86400 AS INT)
               FROM task_instance
               WHERE dag_id = ? AND run_id = ?
               ORDER BY start_date""",
            (args.dag, run_id)))
        task_seconds = sum(d for _, _, _, d in tasks if d)
        grand_task_seconds += task_seconds
        # try_number accumulates across `--reset-dagruns`, so a task showing
        # try 4 here may have run cleanly this time and failed three times in
        # earlier, discarded attempts. Reporting that as "needed a retry" would
        # be wrong, so it is labelled as cumulative rather than per-run.
        cumulative_attempts = sum(1 for _, _, tn, _ in tasks if tn and tn > 1)

        print(f"  {run_id}   [{state}]")
        for task_id, tstate, try_n, dur in tasks:
            flag = f"  (try {try_n})" if try_n and try_n > 1 else ""
            print(f"      {task_id:<26} {str(tstate):<9} "
                  f"{str(dur) + 's' if dur is not None else '-':>7}{flag}")
        print(f"      {'sum of task durations':<26} {task_seconds:>16}s")
        if wall:
            overhead = wall - task_seconds
            print(f"      {'dag run wall clock':<26} {wall:>16}s "
                  f"({overhead}s scheduling and retry waiting)")
        if cumulative_attempts:
            print(f"      {cumulative_attempts} task(s) carry try_number > 1 "
                  f"(cumulative across resets, not retries in this run)")
        print()

    n = len(runs)
    print(f"  {n} quarter(s), {grand_task_seconds}s of task time "
          f"({grand_task_seconds/60:.1f} min)")
    print(f"  mean per quarter: {grand_task_seconds/n:.0f}s "
          f"({grand_task_seconds/n/60:.1f} min)")
    print()
    print(f"  Extrapolated to 8 quarters: {8*grand_task_seconds/n/60:.0f} min.")
    print("  That is an extrapolation from a measured 2-quarter run, not a")
    print("  measurement of 8. Silver grows slightly with each quarter because")
    print("  the MERGE target gets larger, so the real figure would be a little")
    print("  higher than linear.")

    return 0


if __name__ == "__main__":
    sys.exit(main())
