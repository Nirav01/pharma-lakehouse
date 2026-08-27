"""Build the additive aggregates.

Usage:
    python src/gold/build_aggregates.py

## agg_adverse_event_month

Grain: event month, drug_key, seriousness flag, reporter country.

Every measure is a plain count or sum. That is not a stylistic preference, it is
the entire contract: because the measures are additive, a quarterly or annual
figure is `SUM()` over the monthly rows and never needs to go back to the fact
table. DQ10 asserts that agreement exactly, with no tolerance.

**What is deliberately not in here: a distinct case count.** It would be the
most useful column in the table and it would silently poison it. Distinct counts
do not add - a case reported in January and amended in February appears in both
months, so summing a monthly distinct count over a quarter double counts it.
Anyone who then rolled the aggregate up to a year would get a number that looks
plausible and is wrong. If a distinct case count is needed, it has to come from
the fact table at the grain being asked for.

**Rows with unusable dates are excluded and counted, not silently dropped.**
Only day and month precision can be placed in a calendar month.

The size of that exclusion turned out to be the most important thing I learned
building this: **54% of fact rows cannot enter the monthly aggregate**, and
almost all of it is reporters never supplying an event date at all rather than
supplying an imprecise one. 1,600,861 of 2,819,268 cases have a NULL event date.

That is a property of spontaneous reporting, not a parsing failure - but it
means "adverse events per month" over this data silently describes only the 43%
of cases where somebody filled in the date field. Publishing the excluded share
next to the aggregate is the difference between a number and a misleading one.

## agg_drug_year

Part D is annual at source. Building a monthly version of it would mean
inventing a distribution across months that the data does not contain, so it
gets its own annual aggregate and no pretence otherwise.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.io import (
    delta_exists, new_batch_id, read_delta, table_path, write_delta_full,
)
from src.common.metrics import record
from src.common.spark import get_spark

# Only these precisions can be placed in a calendar month.
DATEABLE = ["day", "month"]


def build_agg_adverse_event_month(spark: SparkSession, batch_id: str) -> bool:
    fact_p = table_path("gold", "fact_adverse_event_drug")
    if not delta_exists(spark, fact_p):
        print("  [agg_adverse_event_month] fact missing - skipped")
        return False

    fact = read_delta(spark, fact_p)
    total = fact.count()

    dateable = fact.filter(F.col("event_date_precision").isin(DATEABLE))
    n_dateable = dateable.count()
    n_excluded = total - n_dateable

    agg = (
        dateable
        .groupBy("event_month", "drug_key", "is_serious", "reporter_country")
        .agg(
            F.count("*").alias("event_count"),
            F.sum(F.when(F.col("is_death"), 1).otherwise(0)).alias("death_count"),
            F.sum(F.coalesce(F.col("reaction_count"), F.lit(0))).alias("reaction_count_total"),
        )
        .withColumn("_gold_load_ts", F.current_timestamp())
    )

    write_delta_full(agg, table_path("gold", "agg_adverse_event_month"),
                     partition_by="event_month", merge_schema=True)

    n_rows = agg.count()
    agg_sum = agg.agg(F.sum("event_count")).collect()[0][0] or 0

    # Break the exclusion down. "54% excluded" invites the assumption that the
    # parser is failing; almost all of it is reporters never supplying an event
    # date at all, which is a property of spontaneous reporting rather than a
    # data engineering problem, and the two deserve different reactions.
    n_null_date = (fact.filter(F.col("event_date_raw").isNull()).count()
                   if "event_date_raw" in fact.columns else None)

    print(f"  [agg_adverse_event_month] {n_rows:,} aggregate rows")
    print(f"       fact rows                : {total:,}")
    print(f"       dateable (day or month)  : {n_dateable:,}")
    print(f"       excluded (year/unknown)  : {n_excluded:,} "
          f"({100.0*n_excluded/total:.2f}%)")
    if n_null_date is not None:
        print(f"         of which no date reported: {n_null_date:,} "
              f"({100.0*n_null_date/total:.2f}% of all rows)")
    print(f"       SUM(event_count)         : {agg_sum:,}")

    # The reconciliation, checked here as well as in DQ10 - a mismatch should
    # stop the build rather than be discovered later in a report.
    if agg_sum != n_dateable:
        print(f"  RECONCILIATION FAILED: aggregate sums to {agg_sum:,}, "
              f"fact has {n_dateable:,} dateable rows", file=sys.stderr)
        return False
    print("       reconciles exactly to the fact")

    record(
        spark, run_id=batch_id, layer="gold", stage="aggregate",
        table_name="agg_adverse_event_month", partition_scope="all",
        values={
            "aggregate_rows": n_rows,
            "fact_rows": total,
            "fact_rows_dateable": n_dateable,
            "fact_rows_excluded": n_excluded,
            "excluded_pct": round(100.0 * n_excluded / total, 4) if total else 0.0,
            "aggregate_event_sum": agg_sum,
        },
    )
    return True


def build_agg_drug_year(spark: SparkSession, batch_id: str) -> bool:
    fact_p = table_path("gold", "fact_prescriber_drug_year")
    if not delta_exists(spark, fact_p):
        print("  [agg_drug_year] fact missing - skipped")
        return False

    fact = read_delta(spark, fact_p)
    agg = (
        fact
        .groupBy("data_year", "drug_key", "brnd_name", "gnrc_name")
        .agg(
            F.count("*").alias("prescriber_count"),
            F.sum(F.coalesce(F.col("tot_clms"), F.lit(0.0))).alias("total_claims"),
            F.sum(F.coalesce(F.col("tot_30day_fills"), F.lit(0.0))).alias("total_30day_fills"),
            F.sum(F.coalesce(F.col("tot_drug_cst"), F.lit(0.0))).alias("total_drug_cost"),
            # Summed only over rows CMS did not suppress, and the suppressed row
            # count is carried alongside so the gap is visible rather than
            # looking like a real zero.
            F.sum(F.when(~F.col("benes_suppressed"),
                         F.coalesce(F.col("tot_benes"), F.lit(0.0))).otherwise(0.0))
             .alias("total_beneficiaries_unsuppressed"),
            F.sum(F.when(F.col("benes_suppressed"), 1).otherwise(0))
             .alias("rows_with_suppressed_benes"),
        )
        .withColumn("_gold_load_ts", F.current_timestamp())
    )
    write_delta_full(agg, table_path("gold", "agg_drug_year"),
                     partition_by="data_year", merge_schema=True)

    n_rows = agg.count()
    fact_rows = fact.count()
    agg_prescribers = agg.agg(F.sum("prescriber_count")).collect()[0][0] or 0
    print(f"  [agg_drug_year] {n_rows:,} aggregate rows")
    print(f"       fact rows: {fact_rows:,}, SUM(prescriber_count): {agg_prescribers:,}")
    if agg_prescribers != fact_rows:
        print("  RECONCILIATION FAILED", file=sys.stderr)
        return False
    print("       reconciles exactly to the fact")

    record(
        spark, run_id=batch_id, layer="gold", stage="aggregate",
        table_name="agg_drug_year", partition_scope="all",
        values={"aggregate_rows": n_rows, "fact_rows": fact_rows,
                "aggregate_prescriber_sum": agg_prescribers},
    )
    return True


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--only", help="comma separated subset")
    args = ap.parse_args()

    spark = get_spark("gold_build_aggregates")
    batch_id = new_batch_id("agg_")
    print("gold aggregates")

    builders = {
        "agg_adverse_event_month": build_agg_adverse_event_month,
        "agg_drug_year": build_agg_drug_year,
    }
    wanted = list(builders) if not args.only else [k.strip() for k in args.only.split(",")]

    ok = True
    for name in wanted:
        ok = builders[name](spark, batch_id) and ok

    spark.stop()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
