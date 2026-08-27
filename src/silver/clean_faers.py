"""Conform one FAERS quarter into silver.

Usage:
    python src/silver/clean_faers.py --quarter 2024Q2

Two different shapes of table come out of this, and the split is deliberate.

`silver.faers_demo` is **one row per case**, not per case version. A FAERS case
is amended over time and each amendment arrives as a new row in a later quarter,
carrying the same caseid with a higher caseversion. Counting DEMO rows therefore
overcounts events, and the size of that overcount is one of the numbers this
project exists to measure.

Deduplication is inherently global: the winning version of a case may arrive in
a quarter I have not processed yet. So this table is maintained with a Delta
MERGE keyed on caseid, which updates a row only when the incoming version is
strictly higher. That gives me three properties I want:

  * incremental - I process one quarter, not the whole history
  * idempotent  - re-running a quarter changes nothing, because no incoming
                  version is strictly higher than itself
  * order independent - replaying an old quarter after a newer one cannot
                  downgrade a case, because the condition still fails

The child tables (drug, reac, outc, indi, ther, rpsr) are keyed on primaryid,
which identifies a specific case *version*. They are conformed and written
partition-scoped with replaceWhere on _ingest_quarter, and never deduplicated
here. The filter to surviving versions happens once, at fact build time, by
joining to the primaryid that won in faers_demo. Doing it in both places would
be duplicated logic with two chances to disagree.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.common.io import (
    delta_exists, new_batch_id, read_delta, table_path, write_delta_partition,
)
from src.common.metrics import record
from src.common.spark import get_spark
from src.silver.dates import event_month, resolved_date_columns

PARTITION_KEY = "_ingest_quarter"

# FAERS date fields worth resolving. event_dt is the one that matters for the
# monthly grain; the others are useful for lag analysis and for DQ.
DATE_FIELDS = {
    "event_dt": "event",
    "init_fda_dt": "init_fda",
    "fda_dt": "fda",
    "rept_dt": "rept",
}

CHILD_TABLES = ("drug", "reac", "outc", "indi", "ther", "rpsr")


def conform_demo(df: DataFrame) -> DataFrame:
    """Type the DEMO columns and resolve its dates."""
    out = (
        df
        .withColumn("primaryid", F.col("primaryid").cast("long"))
        .withColumn("caseid", F.col("caseid").cast("long"))
        .withColumn("caseversion", F.col("caseversion").cast("int"))
        .withColumn("age", F.col("age").cast("double"))
        .withColumn("wt", F.col("wt").cast("double"))
        # Trimmed and upper-cased so a join key never fails on whitespace.
        .withColumn("sex", F.upper(F.trim(F.col("sex"))))
        .withColumn("reporter_country", F.upper(F.trim(F.col("reporter_country"))))
        .withColumn("occr_country", F.upper(F.trim(F.col("occr_country"))))
        .withColumn("rept_cod", F.upper(F.trim(F.col("rept_cod"))))
    )
    for src_col, name in DATE_FIELDS.items():
        if src_col in out.columns:
            out = resolved_date_columns(out, src_col, name)
    return out.withColumn("event_month", event_month("event_date"))


def latest_per_case(df: DataFrame) -> DataFrame:
    """Keep one row per caseid: the highest caseversion.

    The tie case is real and needs a stated rule. The same caseid at the same
    caseversion can appear in two quarters, because FDA republishes. Ordering by
    caseversion alone leaves row_number to pick arbitrarily, which makes the
    pipeline non-deterministic - the same input could produce a different row on
    a rerun, and that would quietly break reproducibility.

    So the ordering is fully specified: highest version, then latest ingest
    quarter, then highest primaryid. The last term is arbitrary but it is
    *deterministic*, which is the property that actually matters. DQ03 asserts
    no ties survive.
    """
    w = Window.partitionBy("caseid").orderBy(
        F.col("caseversion").desc_nulls_last(),
        F.col(PARTITION_KEY).desc_nulls_last(),
        F.col("primaryid").desc_nulls_last(),
    )
    return (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def merge_demo(spark: SparkSession, incoming: DataFrame, path: str) -> None:
    """Upsert on caseid, keeping the higher version.

    The condition on the update is what makes this safe to replay in any order.
    """
    if not delta_exists(spark, path):
        (incoming.write.format("delta")
         .partitionBy("event_month")
         .option("mergeSchema", "true")
         .mode("overwrite")
         .save(path))
        return

    target = DeltaTable.forPath(spark, path)
    (
        target.alias("t")
        .merge(incoming.alias("s"), "t.caseid = s.caseid")
        .whenMatchedUpdateAll(condition="s.caseversion > t.caseversion")
        .whenNotMatchedInsertAll()
        .execute()
    )


def apply_deletions(spark: SparkSession, quarter: str, demo_path: str) -> int:
    """Remove cases FDA withdrew - across every quarter, not just this one.

    Each quarter ships a Deleted/ file of case ids that have been retracted.
    Keeping the latest version of a case FDA has since deleted is confidently
    wrong in a way that no uniqueness check would ever catch, because the row is
    perfectly well-formed. It just should not be there.

    ## Why this reads every quarter's delete list, not the current one

    It originally filtered to the quarter being processed, which was wrong and
    broke replay. The Airflow backfill caught it: re-running 2024Q2 failed DQ13
    with 3,560 surviving deleted cases.

    The reason is that the two mechanisms in this job have different symmetry.
    The version MERGE is genuinely order independent - no incoming caseversion
    is ever strictly greater than itself, so replaying a quarter is a no-op.
    Deletion is not symmetric that way. Replaying 2024Q2 re-inserts its DEMO
    rows, including cases that a *later* quarter has since withdrawn, and a
    quarter-scoped delete list has no idea those withdrawals exist.

    Withdrawal is monotonic: once FDA retracts a case it stays retracted. So the
    honest scope for the delete step is every delete list ever landed, which
    makes replaying any quarter converge on the same state regardless of order.

    The cost is that this step no longer scales with the quarter - it re-reads
    the full delete list each run. That list is 42,546 rows, so the cost is
    nothing, and correctness under replay is worth considerably more than
    saving a scan of it.
    """
    del_path = table_path("bronze", "faers_delete")
    if not delta_exists(spark, del_path) or not delta_exists(spark, demo_path):
        return 0

    deleted = (
        read_delta(spark, del_path)
        .select(F.col("caseid").cast("long").alias("caseid"))
        .filter(F.col("caseid").isNotNull())
        .distinct()
    )
    n = deleted.count()
    if n == 0:
        return 0

    target = DeltaTable.forPath(spark, demo_path)
    before = target.toDF().count()
    target.alias("t").merge(
        deleted.alias("d"), "t.caseid = d.caseid"
    ).whenMatchedDelete().execute()
    after = target.toDF().count()
    return before - after


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--quarter", required=True)
    args = ap.parse_args()
    quarter = args.quarter.upper()

    spark = get_spark(f"silver_faers_{quarter}")
    batch_id = new_batch_id("silver_faers_")
    demo_path = table_path("silver", "faers_demo")

    print(f"silver FAERS {quarter}")
    print(f"  batch: {batch_id}")

    # ---------------------------------------------------------------- demo --
    bronze_demo = (
        read_delta(spark, table_path("bronze", "faers_demo"))
        .filter(F.col(PARTITION_KEY) == quarter)
    )
    rows_in = bronze_demo.count()
    if rows_in == 0:
        print(f"  no bronze rows for {quarter} - did land_faers run?", file=sys.stderr)
        spark.stop()
        return 1

    distinct_cases = bronze_demo.select("caseid").distinct().count()
    conformed = conform_demo(bronze_demo)
    winners = latest_per_case(conformed).cache()
    rows_kept = winners.count()

    merge_demo(spark, winners, demo_path)
    n_deleted = apply_deletions(spark, quarter, demo_path)
    silver_rows = read_delta(spark, demo_path).count()

    # Duplicate rate *within this quarter*.
    #
    # Measured and kept, but the expected value is exactly 0 and it is 0 for all
    # eight quarters: FDA ships one row per case per quarterly file. Supersession
    # happens *across* quarters, when a case is amended and republished with a
    # higher caseversion in a later file.
    #
    # So this number is not the interesting one, and quoting it as "the
    # duplicate rate" would badly understate the problem. The cross-quarter
    # figure is computed separately in src/silver/dedup_summary.py, which is
    # where the headline inflation number comes from. This stays as a guard: if
    # it ever stops being 0, FDA changed the file format.
    dup_pct_in_quarter = round(100.0 * (rows_in - distinct_cases) / rows_in, 4) if rows_in else 0.0

    print(f"  demo: {rows_in:,} bronze rows -> {rows_kept:,} kept "
          f"({distinct_cases:,} distinct cases, {dup_pct_in_quarter:.4f}% superseded in-quarter)")
    print(f"  deleted cases removed: {n_deleted:,}")
    print(f"  silver.faers_demo now holds {silver_rows:,} cases")

    record(
        spark,
        run_id=batch_id, layer="silver", stage="dedup",
        table_name="faers_demo", partition_scope=f"{PARTITION_KEY}={quarter}",
        values={
            "rows_in": rows_in,
            "distinct_caseid": distinct_cases,
            "rows_kept": rows_kept,
            "in_quarter_duplicate_rate_pct": dup_pct_in_quarter,
            "deleted_cases_removed": n_deleted,
            "silver_rows_total": silver_rows,
        },
    )
    winners.unpersist()

    # -------------------------------------------------------------- children --
    for table in CHILD_TABLES:
        src = table_path("bronze", f"faers_{table}")
        if not delta_exists(spark, src):
            print(f"  [{table}] no bronze table - skipped")
            continue
        child = read_delta(spark, src).filter(F.col(PARTITION_KEY) == quarter)
        n = child.count()
        if n == 0:
            print(f"  [{table}] no rows for {quarter} - skipped")
            continue

        child = (
            child
            .withColumn("primaryid", F.col("primaryid").cast("long"))
            .withColumn("caseid", F.col("caseid").cast("long"))
        )
        if table == "drug":
            child = child.withColumn("drug_seq", F.col("drug_seq").cast("int"))

        tgt = table_path("silver", f"faers_{table}")
        write_delta_partition(child, tgt, PARTITION_KEY, quarter, merge_schema=True)
        print(f"  [{table}] {n:,} rows")
        record(
            spark,
            run_id=batch_id, layer="silver", stage="conform",
            table_name=f"faers_{table}", partition_scope=f"{PARTITION_KEY}={quarter}",
            values={"rows_out": n},
        )

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
