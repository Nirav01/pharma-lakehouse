"""Measure how much naive counting would inflate FAERS event totals.

Usage:
    python src/silver/dedup_summary.py

This exists because the per-quarter duplicate rate is the wrong measurement, and
I only found that out by running it: within any single quarterly file, each
caseid appears exactly once. The in-quarter duplicate rate is 0% for all eight
quarters.

The real problem is across files. A FAERS case is amended over time and each
amendment is republished as a new row in a later quarter, with the same caseid
and a higher caseversion. So anyone who concatenates eight quarters and counts
rows is counting the same case several times over.

That is the number worth reporting, and it is what this computes: total DEMO
rows landed across all quarters, against distinct cases surviving in silver, and
the gap between them expressed as inflation.

Reported separately from the deleted cases, because they are different
phenomena. A superseded version is a case I already have a better copy of; a
deleted case is one FDA has withdrawn entirely. Lumping them into one "removed"
figure would hide both.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F

from src.common.io import delta_exists, new_batch_id, read_delta, table_path
from src.common.metrics import record
from src.common.spark import get_spark

PARTITION_KEY = "_ingest_quarter"


def main() -> int:
    spark = get_spark("silver_dedup_summary")
    batch_id = new_batch_id("dedupsum_")

    bronze_p = table_path("bronze", "faers_demo")
    silver_p = table_path("silver", "faers_demo")
    delete_p = table_path("bronze", "faers_delete")
    for p in (bronze_p, silver_p):
        if not delta_exists(spark, p):
            print(f"missing {p}", file=sys.stderr)
            spark.stop()
            return 1

    bronze = read_delta(spark, bronze_p)
    silver = read_delta(spark, silver_p)

    quarters = sorted(r[0] for r in bronze.select(PARTITION_KEY).distinct().collect())
    bronze_rows = bronze.count()
    bronze_distinct_cases = bronze.select("caseid").distinct().count()
    silver_cases = silver.count()

    deleted_ids = 0
    if delta_exists(spark, delete_p):
        deleted_ids = (read_delta(spark, delete_p)
                       .select("caseid").distinct().count())

    # How many bronze rows were superseded versions rather than distinct cases.
    superseded = bronze_rows - bronze_distinct_cases
    inflation_pct = 100.0 * superseded / bronze_distinct_cases if bronze_distinct_cases else 0.0
    duplicate_pct = 100.0 * superseded / bronze_rows if bronze_rows else 0.0

    # Version distribution: how many cases carry more than one version.
    versions = (bronze.groupBy("caseid")
                .agg(F.count("*").alias("n_versions")))
    multi = versions.filter(F.col("n_versions") > 1).count()
    max_versions = versions.agg(F.max("n_versions")).collect()[0][0]

    print("FAERS deduplication, across all quarters")
    print(f"  quarters landed              : {len(quarters)}  {quarters[0]}..{quarters[-1]}")
    print(f"  bronze DEMO rows             : {bronze_rows:,}")
    print(f"  distinct caseid in bronze    : {bronze_distinct_cases:,}")
    print(f"  superseded version rows      : {superseded:,}")
    print()
    print(f"  duplicate rate (of raw rows) : {duplicate_pct:.4f}%")
    print(f"  naive overcount vs true cases: {inflation_pct:.4f}%")
    print()
    print(f"  cases with >1 version        : {multi:,} "
          f"({100.0*multi/bronze_distinct_cases:.2f}% of cases)")
    print(f"  most versions on one case    : {max_versions}")
    print()
    print(f"  distinct deleted case ids    : {deleted_ids:,}")
    print(f"  cases surviving in silver    : {silver_cases:,}")
    print()
    print(f"  So counting bronze rows would report {bronze_rows:,} cases when the")
    print(f"  answer is {silver_cases:,} - an overcount of "
          f"{100.0*(bronze_rows-silver_cases)/silver_cases:.2f}%.")

    record(
        spark,
        run_id=batch_id, layer="silver", stage="dedup_summary",
        table_name="faers_demo", partition_scope="all_quarters",
        values={
            "quarters": len(quarters),
            "bronze_demo_rows": bronze_rows,
            "bronze_distinct_caseid": bronze_distinct_cases,
            "superseded_version_rows": superseded,
            "duplicate_rate_pct": round(duplicate_pct, 4),
            "naive_overcount_pct": round(inflation_pct, 4),
            "cases_with_multiple_versions": multi,
            "max_versions_on_one_case": max_versions,
            "distinct_deleted_caseids": deleted_ids,
            "silver_cases": silver_cases,
            "end_to_end_overcount_pct": round(
                100.0 * (bronze_rows - silver_cases) / silver_cases, 4)
            if silver_cases else 0.0,
        },
    )

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
