"""Find out why fact_adverse_event_drug violates its declared grain.

Usage:
    python scripts/inspect_fact_grain.py

DQ15 asserts one row per (caseid, drug_seq) and found 216,810 violations. Either
my grain statement is wrong or the build is, and guessing which would be the
worst possible response to a failing data quality rule.

The hypothesis to test: silver.faers_drug is written partition-scoped per
ingest quarter and is never deduplicated - only faers_demo is. FDA republishes,
so the same primaryid can appear in more than one quarterly file. The fact joins
drug to demo on primaryid, so a case version present in two quarters would
produce two identical fact rows.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from src.common.io import read_delta, table_path
from src.common.spark import get_spark


def main() -> int:
    spark = get_spark("inspect_fact_grain", driver_mem="6g")

    drug = read_delta(spark, table_path("silver", "faers_drug"))
    total = drug.count()
    distinct_pk = drug.select("primaryid", "drug_seq").distinct().count()

    print("silver.faers_drug")
    print(f"  rows                        : {total:,}")
    print(f"  distinct (primaryid, drug_seq): {distinct_pk:,}")
    print(f"  surplus rows                : {total - distinct_pk:,}")

    # How many quarters does a repeated primaryid appear in?
    per_pid = (drug.groupBy("primaryid")
               .agg(F.countDistinct("_ingest_quarter").alias("quarters"))
               .groupBy("quarters").count().orderBy("quarters"))
    print("\n  primaryids by number of quarters they appear in:")
    for r in per_pid.collect():
        print(f"    {r['quarters']} quarter(s): {r['count']:,} primaryids")

    # Are the duplicated rows actually identical, or genuinely different?
    dupes = (drug.groupBy("primaryid", "drug_seq")
             .agg(F.countDistinct("_row_hash").alias("distinct_content"),
                  F.count("*").alias("copies"))
             .filter(F.col("copies") > 1))
    n_dupe_keys = dupes.count()
    n_same = dupes.filter(F.col("distinct_content") == 1).count()
    print(f"\n  duplicated (primaryid, drug_seq) keys: {n_dupe_keys:,}")
    print(f"    byte-identical content            : {n_same:,}")
    print(f"    genuinely differing content       : {n_dupe_keys - n_same:,}")

    if n_dupe_keys and n_same == n_dupe_keys:
        print("\n  All duplicates are byte-identical republications of the same")
        print("  case version across quarters. Deduplicating on (primaryid,")
        print("  drug_seq) loses no information.")

    spark.stop()
    return 0


def show_examples() -> int:
    """Print a few actual duplicate groups. Reasoning about a grain violation
    without looking at the rows is how you end up 'fixing' the wrong thing."""
    spark = get_spark("inspect_fact_grain_examples", driver_mem="6g")
    drug = read_delta(spark, table_path("silver", "faers_drug"))

    dupe_keys = (drug.groupBy("primaryid", "drug_seq")
                 .agg(F.count("*").alias("n"))
                 .filter(F.col("n") > 1)
                 .orderBy(F.col("n").desc())
                 .limit(3))

    sample = drug.join(dupe_keys.drop("n"), ["primaryid", "drug_seq"], "inner")
    (sample.select("primaryid", "caseid", "drug_seq", "role_cod", "drugname",
                   "prod_ai", "_ingest_quarter")
     .orderBy("primaryid", "drug_seq")
     .show(24, truncate=40))

    print("distinct drug_seq values seen:")
    (drug.select("drug_seq").distinct().orderBy("drug_seq").show(12))

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(show_examples() if "--examples" in sys.argv else main())
