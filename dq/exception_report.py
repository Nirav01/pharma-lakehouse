"""Write the exception report for a run.

Usage:
    python dq/exception_report.py --logical-date 2026-08-27
    python dq/exception_report.py --run-id dq_20260827T...

Produces `docs/exceptions/<logical_date>.md` from `meta.dq_results`.

This is the task the DAG runs with `trigger_rule="all_done"`, so it executes
whether the run succeeded or failed. That matters more than it sounds: a run
that fails is precisely the run whose evidence I want written down, and a report
that only exists for successful runs documents nothing worth documenting.

The report is generated from the results table rather than from the checks as
they run, so it is a query over the audit trail rather than a second, parallel
account of what happened. If the table and the report ever disagree, the table
is right.
"""
from __future__ import annotations

import argparse
import sys
from datetime import date, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from dq.engine import results_path
from src.common.io import delta_exists, read_delta
from src.common.spark import get_spark

REPORT_DIR = Path(__file__).resolve().parents[1] / "docs" / "exceptions"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--logical-date")
    ap.add_argument("--run-id")
    ap.add_argument("--out", help="override output path")
    args = ap.parse_args()

    spark = get_spark("dq_exception_report", driver_mem="2g")
    path = results_path()
    if not delta_exists(spark, path):
        print("no dq_results table yet - has run_checks.py run?", file=sys.stderr)
        spark.stop()
        return 1

    df = read_delta(spark, path)
    logical = args.logical_date or str(date.today())
    if args.run_id:
        df = df.filter(F.col("run_id") == args.run_id)
        title_scope = f"run `{args.run_id}`"
    else:
        df = df.filter(F.col("logical_date") == F.lit(logical).cast("date"))
        title_scope = f"logical date `{logical}`"

    rows = df.orderBy(
        # Failures first: the report should open with what needs attention.
        F.when(F.col("status") == "fail", 0)
         .when(F.col("status") == "warn", 1).otherwise(2),
        "layer", "table_name", "rule_id",
    ).collect()

    if not rows:
        print(f"no dq_results rows for {title_scope}", file=sys.stderr)
        spark.stop()
        return 1

    n_fail = sum(1 for r in rows if r["status"] == "fail")
    n_warn = sum(1 for r in rows if r["status"] == "warn")
    n_pass = sum(1 for r in rows if r["status"] == "pass")
    overall = "FAILED" if n_fail else ("PASSED WITH WARNINGS" if n_warn else "PASSED")

    lines = []
    lines.append(f"# Data quality exception report")
    lines.append("")
    lines.append(f"**Scope:** {title_scope}  ")
    lines.append(f"**Generated:** {datetime.utcnow():%Y-%m-%d %H:%M:%S} UTC  ")
    lines.append(f"**Outcome:** {overall}")
    lines.append("")
    lines.append(f"{n_pass} passed, {n_warn} warned, {n_fail} failed "
                 f"across {len({r['table_name'] for r in rows})} tables.")
    lines.append("")

    if n_fail or n_warn:
        lines.append("## Exceptions")
        lines.append("")
        lines.append("| Status | Rule | Layer | Table | Scope | Failing | Scanned | Threshold |")
        lines.append("|---|---|---|---|---|---|---|---|")
        for r in rows:
            if r["status"] == "pass":
                continue
            lines.append(
                f"| **{r['status'].upper()}** | {r['rule_id']} {r['rule_name']} "
                f"| {r['layer']} | `{r['table_name']}` | {r['partition_scope']} "
                f"| {r['rows_failed']:,} | {r['rows_scanned']:,} | {r['threshold']} |"
            )
        lines.append("")

        lines.append("### Detail")
        lines.append("")
        for r in rows:
            if r["status"] == "pass":
                continue
            lines.append(f"**{r['rule_id']} - {r['rule_name']}** "
                         f"(`{r['table_name']}`, {r['status']})")
            lines.append("")
            if r["detail"]:
                lines.append(f"- {r['detail']}")
            if r["fail_pct"]:
                lines.append(f"- {r['fail_pct']:.4f}% of rows scanned")
            if r["sample_failing_keys"]:
                keys = ", ".join(f"`{k}`" for k in r["sample_failing_keys"])
                lines.append(f"- sample failing keys: {keys}")
            lines.append("")
    else:
        lines.append("No exceptions. Every rule passed.")
        lines.append("")

    lines.append("## All checks")
    lines.append("")
    lines.append("| Status | Rule | Type | Severity | Table | Scope | Failing |")
    lines.append("|---|---|---|---|---|---|---|")
    for r in rows:
        lines.append(
            f"| {r['status']} | {r['rule_id']} | {r['rule_type']} | {r['severity']} "
            f"| `{r['table_name']}` | {r['partition_scope']} | {r['rows_failed']:,} |"
        )
    lines.append("")
    lines.append("---")
    lines.append("")
    lines.append("Generated from `meta.dq_results`, which is append-only. "
                 "If this report and that table disagree, the table is right.")
    lines.append("")

    out = Path(args.out) if args.out else REPORT_DIR / f"{logical}.md"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("\n".join(lines), encoding="utf-8")

    print(f"{overall}: {n_pass} passed, {n_warn} warned, {n_fail} failed")
    print(f"written to {out}")

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
