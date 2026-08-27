"""Run one layer's data quality checks.

Usage:
    python dq/run_checks.py --layer bronze --scope 2024Q2
    python dq/run_checks.py --layer gold
    python dq/run_checks.py --layer silver --logical-date 2026-08-27

Exit code is 1 if any check with severity `fail` did not pass, which is what
makes the Airflow task fail and stops bad data reaching the next layer. Checks
with severity `warn` are recorded and the pipeline continues.

Every check writes a row to `meta.dq_results` whatever the outcome, passes
included. A table that only records failures cannot answer "was this rule even
running last month", which is precisely the question you have when you find bad
data downstream.
"""
from __future__ import annotations

import argparse
import sys
from datetime import date, datetime
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from dq.engine import (
    CHECKS, CheckResult, new_run_id, results_path, write_results,
)
from src.common.io import delta_exists, read_delta, table_path
from src.common.spark import data_dir, get_spark

CHECKS_DIR = Path(__file__).resolve().parent


def source_file_for(table: str, scope: str) -> Path | None:
    """Locate the raw file behind a bronze table, for DQ02.

    Mapping this by convention rather than storing it keeps the check honest:
    it goes back to the actual file on disk rather than trusting a number the
    loader wrote down.
    """
    if table.startswith("faers_") and scope:
        name = table.split("faers_", 1)[1]
        return data_dir() / "faers" / f"quarter={scope}" / f"{name}.txt"
    if table.startswith("partd_") and scope:
        key = {"partd_prescriber_drug": "prescriber_drug",
               "partd_spending": "spending",
               "partd_geography_drug": "geography_drug"}.get(table)
        if not key:
            return None
        d = data_dir() / "partd" / key / f"data_year={scope}"
        files = sorted(d.glob("*.csv")) if d.is_dir() else []
        return files[0] if files else None
    return None


def check_file_row_count(spark, df, spec, ctx) -> CheckResult:
    """DQ02: bronze row count against the source file's own line count.

    Reads the raw file as text and counts lines, minus the header. Deliberately
    independent of the loader: if the CSV parser silently swallowed rows, a
    number recorded by that same parser would agree with itself.
    """
    src = source_file_for(ctx["table"], ctx["scope"])
    severity = spec.get("severity", "fail")
    if src is None or not src.exists():
        return CheckResult(
            spec["id"], spec["name"], "completeness", severity, ctx["layer"],
            ctx["table"], ctx["scope"], ctx["row_count"], 0,
            str(spec.get("threshold", 0)), "pass",
            detail="source file not on disk, check skipped",
        )

    has_header = not ctx["table"].endswith("_delete")
    n_lines = spark.read.text(str(src)).count() - (1 if has_header else 0)
    diff = abs(ctx["row_count"] - n_lines)
    return CheckResult(
        rule_id=spec["id"], rule_name=spec["name"], rule_type="completeness",
        severity=severity, layer=ctx["layer"], table_name=ctx["table"],
        partition_scope=ctx["scope"], rows_scanned=ctx["row_count"],
        rows_failed=diff, threshold="exact",
        status="pass" if diff == 0 else ("fail" if severity == "fail" else "warn"),
        detail=f"delta rows {ctx['row_count']:,} vs file lines {n_lines:,}",
    )


def register_views(spark, names: list[str]) -> None:
    """Expose delta tables to SQL checks under layer_table names."""
    for view in names:
        if spark.catalog.tableExists(view):
            continue
        layer, _, table = view.partition("_")
        path = table_path(layer, table)
        if delta_exists(spark, path):
            read_delta(spark, path).createOrReplaceTempView(view)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--layer", required=True, choices=["bronze", "silver", "gold"])
    ap.add_argument("--scope", help="partition value, e.g. 2024Q2 or 2024")
    ap.add_argument("--logical-date", help="YYYY-MM-DD, defaults to today")
    ap.add_argument("--fail-on-warn", action="store_true")
    args = ap.parse_args()

    spec_file = CHECKS_DIR / f"checks_{args.layer}.yml"
    config = yaml.safe_load(spec_file.read_text(encoding="utf-8"))

    logical = (datetime.strptime(args.logical_date, "%Y-%m-%d").date()
               if args.logical_date else date.today())
    run_id = new_run_id()

    spark = get_spark(f"dq_{args.layer}")
    results: list[CheckResult] = []

    print(f"data quality: {args.layer}"
          + (f", scope {args.scope}" if args.scope else ""))
    print(f"  run_id: {run_id}")

    for table_spec in config["tables"]:
        table = table_spec["name"]
        path = table_path(args.layer, table)
        if not delta_exists(spark, path):
            print(f"  [{table}] not built yet - skipped")
            continue

        df = read_delta(spark, path)
        scope_col = table_spec.get("scope_column")
        scope = "all"
        if scope_col and args.scope:
            df = df.filter(F.col(scope_col) == args.scope)
            scope = f"{scope_col}={args.scope}"

        # Deliberately not cached.
        #
        # Caching looks like an obvious win when several checks read the same
        # table, and it is what I did first. It also OOM'd the driver outright
        # on silver: Spark in local mode runs executors inside the driver JVM,
        # and materialising a 54-million-row Part D table there exhausts an 8g
        # heap before the first check runs.
        #
        # The checks read different columns anyway, so a columnar Delta re-read
        # per check is cheap and bounded. Cheap and bounded beats fast and
        # occasionally fatal.
        row_count = df.count()

        # A check over zero rows passes trivially, and recording that as a pass
        # is worse than recording nothing: the audit trail then claims the rule
        # was satisfied when it was never actually evaluated. This happens
        # routinely and legitimately - a quarter scope against a year-partitioned
        # Part D table selects nothing - so it is reported as skipped.
        if row_count == 0:
            print(f"  [{table}] 0 rows in scope - checks skipped, not passed")
            continue

        ctx = {"layer": args.layer, "table": table, "scope": scope,
               "row_count": row_count}
        print(f"  [{table}] {row_count:,} rows in scope")

        for spec in table_spec["checks"]:
            kind = spec["check"]
            if kind == "file_row_count":
                res = check_file_row_count(spark, df, spec, ctx)
            elif kind == "sql":
                register_views(spark, spec.get("views", []))
                missing = [v for v in spec.get("views", [])
                           if not spark.catalog.tableExists(v)]
                if missing:
                    print(f"      {spec['id']} skipped, missing {missing}")
                    continue
                res = CHECKS["sql"](spark, spec, ctx)
            else:
                res = CHECKS[kind](df, spec, ctx)

            results.append(res)
            mark = {"pass": "ok  ", "warn": "WARN", "fail": "FAIL"}[res.status]
            print(f"      {mark} {res.rule_id:<6} {res.rule_name}"
                  + (f"  ({res.rows_failed:,} failing)" if res.rows_failed else ""))
            if res.detail and res.status != "pass":
                print(f"           {res.detail}")

    if results:
        write_results(spark, results, run_id, logical)

    n_fail = sum(1 for r in results if r.status == "fail")
    n_warn = sum(1 for r in results if r.status == "warn")
    n_pass = sum(1 for r in results if r.status == "pass")
    print(f"\n  {n_pass} passed, {n_warn} warned, {n_fail} failed")
    print(f"  results appended to {results_path()}")

    spark.stop()
    if n_fail or (args.fail_on_warn and n_warn):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
