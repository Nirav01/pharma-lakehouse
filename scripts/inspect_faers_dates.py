"""Show how FAERS event dates actually break down by precision.

Usage:
    python scripts/inspect_faers_dates.py

I wrote this because the monthly aggregate excluded 54% of fact rows and I
wanted to know whether that was the data or my parser. A number that large is
either an important property of the source or a bug, and guessing which is not
good enough.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from src.common.io import read_delta, table_path
from src.common.spark import get_spark


def main() -> int:
    spark = get_spark("inspect_faers_dates", driver_mem="4g")
    demo = read_delta(spark, table_path("silver", "faers_demo"))
    total = demo.count()

    print(f"silver.faers_demo: {total:,} cases\n")
    print("event date precision:")
    for row in (demo.groupBy("event_date_precision").count()
                .orderBy(F.col("count").desc()).collect()):
        print(f"    {str(row['event_date_precision']):<10} {row['count']:>12,}"
              f"  {100.0*row['count']/total:6.2f}%")

    print("\nmost common raw values classified 'unknown':")
    for row in (demo.filter("event_date_precision = 'unknown'")
                .groupBy("event_date_raw").count()
                .orderBy(F.col("count").desc()).limit(10).collect()):
        raw = row["event_date_raw"]
        shown = "<null>" if raw is None else (f"'{raw}'" if raw.strip() else "'' (empty)")
        print(f"    {shown:<20} {row['count']:>12,}")

    print("\nmost common raw values classified 'year':")
    for row in (demo.filter("event_date_precision = 'year'")
                .groupBy("event_date_raw").count()
                .orderBy(F.col("count").desc()).limit(5).collect()):
        print(f"    '{row['event_date_raw']}' {row['count']:>12,}")

    # The same question at the fact grain, which is what the aggregate sees.
    fact = read_delta(spark, table_path("gold", "fact_adverse_event_drug"))
    fact_total = fact.count()
    print(f"\ngold.fact_adverse_event_drug: {fact_total:,} rows")
    for row in (fact.groupBy("event_date_precision").count()
                .orderBy(F.col("count").desc()).collect()):
        print(f"    {str(row['event_date_precision']):<10} {row['count']:>12,}"
              f"  {100.0*row['count']/fact_total:6.2f}%")

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
