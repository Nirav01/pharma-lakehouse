"""Build the type-1 dimensions and the date dimension.

Usage:
    python src/gold/build_dims.py

dim_drug is not here - it is type 2 and lives in scd2_dim_drug.py.

Why these are type 1 and drug is type 2: a fact needs to join to the version of
an attribute that was current when the fact happened only if that attribute
changing would change the meaning of the fact. If a drug's labeler changes, a
2024 adverse event must still attribute to the 2024 manufacturer, or the event
is credited to the wrong company. If a prescriber moves city, nothing
downstream asks what their city was at the time of the claim. So drug tracks
history and prescriber overwrites.

Every dimension gets the -1 unknown member, and every surrogate key is a
deterministic hash of the natural key rather than a sequence. src/gold/keys.py
explains why that matters when a dimension is rebuilt rather than appended to.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.io import (
    delta_exists, new_batch_id, read_delta, table_path, write_delta_full,
)
from src.common.metrics import record
from src.common.spark import get_spark
from src.gold.keys import (
    UNKNOWN_LABEL, assert_no_collisions, surrogate_key, with_unknown_member,
)

# The calendar has to cover the data, not a convenient round number.
#
# I started at 2010 and dbt's relationships test found 52,463 fact rows whose
# date_key had no dim_date row - my own Spark DQ suite never checked date_key
# referential integrity, only drug_key, so it passed a broken model.
#
# Observed event dates run 1968-01-01 to 2029-10-01. 1968 is the FAERS date
# floor enforced in src/silver/dates.py; the 2029 end is a reporter typo that is
# nonetheless a valid date, so the dimension has to accommodate it rather than
# orphan the fact row. Ending at 2035 leaves headroom without inventing meaning.
DATE_FROM = "1968-01-01"
DATE_TO = "2035-12-31"


# ------------------------------------------------------------- dim_date -----
def build_dim_date(spark: SparkSession) -> DataFrame:
    """A generated calendar. No source system needed, so no unknown member is
    strictly required - but one is added anyway, because a fact with an
    unresolvable event date still has to point somewhere."""
    df = (
        spark.sql(f"SELECT explode(sequence(to_date('{DATE_FROM}'), "
                  f"to_date('{DATE_TO}'), interval 1 day)) AS full_date")
        .withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("full_date"))
        .withColumn("quarter", F.quarter("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("month_name", F.date_format("full_date", "MMMM"))
        .withColumn("day_of_month", F.dayofmonth("full_date"))
        .withColumn("day_of_week", F.dayofweek("full_date"))
        .withColumn("day_name", F.date_format("full_date", "EEEE"))
        .withColumn("week_of_year", F.weekofyear("full_date"))
        .withColumn("year_month", F.date_format("full_date", "yyyy-MM"))
        .withColumn("year_quarter", F.concat_ws("Q", F.year("full_date"), F.quarter("full_date")))
        .withColumn("is_weekend", F.dayofweek("full_date").isin(1, 7))
    )
    return with_unknown_member(df, spark, "date_key",
                               overrides={"year_month": UNKNOWN_LABEL})


# ----------------------------------------------------- dim_manufacturer -----
def build_dim_manufacturer(spark: SparkSession) -> DataFrame | None:
    """Manufacturers from two sources, unioned on the normalised key.

    NDC `labeler_name` is the labeler, which is usually but not always the
    manufacturer. Part D spending carries `Mftr_Name`. Neither alone covers the
    space, so both feed in and the normalised key is what merges them.

    The raw variants are kept in an array. That is not decoration: it is the
    evidence for how aggressive the normalisation was, and the thing I would
    look at first if two companies turned out to have been wrongly merged.
    """
    frames = []

    ref_path = table_path("silver", "drug_reference")
    if delta_exists(spark, ref_path):
        ref = read_delta(spark, ref_path)
        latest = ref.agg(F.max("_snapshot_date")).collect()[0][0]
        frames.append(
            ref.filter(F.col("_snapshot_date") == latest)
            .select(F.col("labeler_key").alias("manufacturer_key_nat"),
                    F.col("labeler_name").alias("raw_name"))
            .withColumn("source", F.lit("ndc_labeler"))
        )

    spend_path = table_path("silver", "partd_spending")
    if delta_exists(spark, spend_path):
        frames.append(
            read_delta(spark, spend_path)
            .select(F.col("manufacturer_match_key").alias("manufacturer_key_nat"),
                    F.col("mftr_name").alias("raw_name"))
            .withColumn("source", F.lit("partd_spending"))
        )

    if not frames:
        return None

    allm = frames[0]
    for f in frames[1:]:
        allm = allm.unionByName(f)

    allm = allm.filter(F.col("manufacturer_key_nat").isNotNull()
                       & (F.trim(F.col("manufacturer_key_nat")) != ""))

    df = (
        allm.groupBy("manufacturer_key_nat")
        .agg(
            F.array_sort(F.collect_set("raw_name")).alias("raw_name_variants"),
            F.array_sort(F.collect_set("source")).alias("sources"),
            F.min("raw_name").alias("manufacturer_name"),
        )
        .withColumn("raw_variant_count", F.size("raw_name_variants"))
        .withColumn("manufacturer_key", surrogate_key("manufacturer_key_nat"))
    )
    assert_no_collisions(df, "manufacturer_key", ["manufacturer_key_nat"],
                         "dim_manufacturer")
    return with_unknown_member(
        df, spark, "manufacturer_key",
        overrides={"manufacturer_name": UNKNOWN_LABEL,
                   "manufacturer_key_nat": UNKNOWN_LABEL},
    )


# -------------------------------------------------------- dim_prescriber ----
def build_dim_prescriber(spark: SparkSession) -> DataFrame | None:
    """Type 1: one row per NPI, latest attributes win.

    A prescriber appears once per drug per year, so the source has many rows per
    NPI. The latest data year is taken as current, which is the whole of what
    type 1 means here.
    """
    path = table_path("silver", "partd_prescriber_drug")
    if not delta_exists(spark, path):
        return None

    src = read_delta(spark, path)
    df = (
        src.filter(F.col("prscrbr_npi").isNotNull())
        .groupBy("prscrbr_npi")
        .agg(
            F.max(F.struct(
                F.col("_data_year").cast("int").alias("yr"),
                F.col("prscrbr_last_org_name").alias("last_org_name"),
                F.col("prscrbr_first_name").alias("first_name"),
                F.col("prscrbr_city").alias("city"),
                F.col("prscrbr_state_abrvtn").alias("state"),
                F.col("prscrbr_state_fips").alias("state_fips"),
                F.col("prscrbr_type").alias("prescriber_type"),
            )).alias("latest"),
            F.min(F.col("_data_year").cast("int")).alias("first_seen_year"),
            F.max(F.col("_data_year").cast("int")).alias("last_seen_year"),
        )
        .select(
            F.col("prscrbr_npi").alias("npi"),
            F.col("latest.last_org_name").alias("last_or_org_name"),
            F.col("latest.first_name").alias("first_name"),
            F.col("latest.city").alias("city"),
            F.col("latest.state").alias("state"),
            F.col("latest.state_fips").alias("state_fips"),
            F.col("latest.prescriber_type").alias("prescriber_type"),
            F.col("first_seen_year"),
            F.col("last_seen_year"),
        )
        .withColumn("prescriber_key", surrogate_key("npi"))
    )
    assert_no_collisions(df, "prescriber_key", ["npi"], "dim_prescriber")
    return with_unknown_member(df, spark, "prescriber_key",
                               overrides={"last_or_org_name": UNKNOWN_LABEL})


# --------------------------------------------------------- dim_geography ----
def build_dim_geography(spark: SparkSession) -> DataFrame | None:
    """States and the national roll-up, from the Part D geography file.

    The source mixes both levels in one file, keyed by Prscrbr_Geo_Lvl. Keeping
    the level as an attribute rather than filtering to one means a consumer can
    still get to the national figure, but has to say so explicitly - which is
    the point, because summing state rows and the national row together would
    double count everything.
    """
    path = table_path("silver", "partd_geography_drug")
    if not delta_exists(spark, path):
        return None

    df = (
        read_delta(spark, path)
        .select("prscrbr_geo_lvl", "prscrbr_geo_cd", "prscrbr_geo_desc")
        .distinct()
        .filter(F.col("prscrbr_geo_desc").isNotNull())
        .withColumnRenamed("prscrbr_geo_lvl", "geo_level")
        .withColumnRenamed("prscrbr_geo_cd", "geo_code")
        .withColumnRenamed("prscrbr_geo_desc", "geo_name")
        .withColumn("geography_key", surrogate_key("geo_level", "geo_code", "geo_name"))
    )
    assert_no_collisions(df, "geography_key",
                         ["geo_level", "geo_code", "geo_name"], "dim_geography")
    return with_unknown_member(df, spark, "geography_key",
                               overrides={"geo_name": UNKNOWN_LABEL,
                                          "geo_level": UNKNOWN_LABEL})


BUILDERS = {
    "dim_date": build_dim_date,
    "dim_manufacturer": build_dim_manufacturer,
    "dim_prescriber": build_dim_prescriber,
    "dim_geography": build_dim_geography,
}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--only", help="comma separated subset")
    args = ap.parse_args()

    wanted = list(BUILDERS) if not args.only else \
        [k.strip() for k in args.only.split(",")]

    spark = get_spark("gold_build_dims")
    batch_id = new_batch_id("dims_")
    print("gold dimensions")

    for name in wanted:
        df = BUILDERS[name](spark)
        if df is None:
            print(f"  [{name}] source missing - skipped")
            continue
        write_delta_full(df, table_path("gold", name), merge_schema=True)
        n = df.count()
        print(f"  [{name}] {n:,} rows (including the -1 unknown member)")
        record(
            spark,
            run_id=batch_id, layer="gold", stage="dimension",
            table_name=name, partition_scope="all",
            values={"members": n},
        )

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
