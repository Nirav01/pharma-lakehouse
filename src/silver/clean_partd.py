"""Conform Part D into silver.

Usage:
    python src/silver/clean_partd.py --year 2024

Three tables, three different problems.

**prescriber_drug** is the straightforward one: type the numerics, normalise the
names, write partition-scoped on _data_year. The only subtlety is suppression,
and it is important. CMS blanks `Tot_Benes` wherever the beneficiary count is
between 1 and 10, to protect patient privacy. Those nulls are the data working
correctly, not missing data, so they are marked with an explicit
`benes_suppressed` flag rather than being left for a null-rate rule to trip over
forever. DQ06 exempts the column by name.

**spending** arrives wide: one block of columns per year, `Tot_Spndng_2020`
through `Tot_Spndng_2024` and so on, all on a single row per drug. That has to
be unpivoted to one row per drug per year before it can be a fact at an annual
grain. The years are discovered from the column names rather than hardcoded, so
next year's release does not silently drop a column. This file is also where
`Mftr_Name` lives, which is what gives dim_manufacturer real values.

**geography_drug** carries both national and state rows in one file,
distinguished by `Prscrbr_Geo_Lvl`. Mixing the two would double-count every
measure, so the level is kept as a column and the grain statement names it.
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.io import (
    delta_exists, new_batch_id, read_delta, table_path, write_delta_partition,
)
from src.common.metrics import record
from src.common.spark import get_spark
from src.silver.normalise import (
    basic_clean, drug_match_key, manufacturer_match_key,
)

PARTITION_KEY = "_data_year"

# Measures on the prescriber file. Everything else is a descriptor.
PRESCRIBER_NUMERIC = [
    "tot_clms", "tot_30day_fills", "tot_day_suply", "tot_drug_cst", "tot_benes",
    "ge65_tot_clms", "ge65_tot_30day_fills", "ge65_tot_drug_cst",
    "ge65_tot_day_suply", "ge65_tot_benes",
]


def clean_prescriber(df: DataFrame) -> DataFrame:
    out = df
    for c in PRESCRIBER_NUMERIC:
        if c in out.columns:
            out = out.withColumn(c, F.col(c).cast("double"))

    out = (
        out
        .withColumn("prscrbr_npi", F.col("prscrbr_npi").cast("long"))
        .withColumn("prscrbr_state_abrvtn", F.upper(F.trim(F.col("prscrbr_state_abrvtn"))))
        .withColumn("prscrbr_city", basic_clean(F.col("prscrbr_city")))
        .withColumn("prscrbr_type", F.trim(F.col("prscrbr_type")))
        .withColumn("brnd_name_key", drug_match_key(F.col("brnd_name")))
        .withColumn("gnrc_name_key", drug_match_key(F.col("gnrc_name")))
    )

    # Suppression made explicit rather than inferred from a null downstream.
    # CMS suppresses a beneficiary count of 1-10; the row is still valid and its
    # claim and cost measures are still real.
    if "tot_benes" in out.columns:
        out = out.withColumn(
            "benes_suppressed",
            F.col("tot_benes").isNull() & F.col("tot_clms").isNotNull(),
        )
    return out


def unpivot_spending(df: DataFrame, data_year: str) -> DataFrame:
    """Wide-by-year to one row per drug per manufacturer per year.

    Year columns are discovered from the header so a new release year is picked
    up automatically instead of being silently ignored.
    """
    years = sorted({m.group(1) for c in df.columns
                    if (m := re.search(r"_(\d{4})$", c))})
    if not years:
        raise ValueError("no year-suffixed columns found in the spending file")

    measures = {
        "tot_spndng": "total_spending",
        "tot_dsg_unts": "total_dosage_units",
        "tot_clms": "total_claims",
        "tot_benes": "total_beneficiaries",
        "avg_spnd_per_dsg_unt_wghtd": "avg_spend_per_dosage_unit",
        "avg_spnd_per_clm": "avg_spend_per_claim",
        "avg_spnd_per_bene": "avg_spend_per_beneficiary",
        "outlier_flag": "outlier_flag",
    }

    frames = []
    for year in years:
        cols = [F.col("brnd_name"), F.col("gnrc_name"),
                F.col("mftr_name"), F.col("tot_mftr"),
                F.lit(year).alias("spend_year")]
        for src, dest in measures.items():
            name = f"{src}_{year}"
            if name in df.columns:
                cast = "string" if dest == "outlier_flag" else "double"
                cols.append(F.col(name).cast(cast).alias(dest))
            else:
                cast = "string" if dest == "outlier_flag" else "double"
                cols.append(F.lit(None).cast(cast).alias(dest))
        frames.append(df.select(*cols))

    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f)

    return (
        out
        # A year block with no spending at all is a structural placeholder for a
        # drug that did not exist yet, not an observation of zero.
        .filter(F.col("total_spending").isNotNull())
        .withColumn("brnd_name_key", drug_match_key(F.col("brnd_name")))
        .withColumn("gnrc_name_key", drug_match_key(F.col("gnrc_name")))
        # Named _match_key, not _key. In gold "key" means a surrogate, and
        # having a natural key called manufacturer_key collide with the
        # surrogate of the same name made a join ambiguous at runtime.
        .withColumn("manufacturer_match_key", manufacturer_match_key(F.col("mftr_name")))
        .withColumn("tot_mftr", F.col("tot_mftr").cast("int"))
    )


def clean_geography(df: DataFrame) -> DataFrame:
    numeric = ["tot_prscrbrs", "tot_clms", "tot_30day_fills", "tot_drug_cst",
               "tot_benes", "ge65_tot_clms", "ge65_tot_30day_fills",
               "ge65_tot_drug_cst", "ge65_tot_benes",
               "lis_bene_cst_shr", "nonlis_bene_cst_shr"]
    out = df
    for c in numeric:
        if c in out.columns:
            out = out.withColumn(c, F.col(c).cast("double"))
    return (
        out
        .withColumn("prscrbr_geo_lvl", F.upper(F.trim(F.col("prscrbr_geo_lvl"))))
        .withColumn("prscrbr_geo_desc", F.trim(F.col("prscrbr_geo_desc")))
        .withColumn("brnd_name_key", drug_match_key(F.col("brnd_name")))
        .withColumn("gnrc_name_key", drug_match_key(F.col("gnrc_name")))
    )


HANDLERS = {
    "partd_prescriber_drug": ("partd_prescriber_drug", clean_prescriber),
    "partd_spending": ("partd_spending", None),          # needs the year arg
    "partd_geography_drug": ("partd_geography_drug", clean_geography),
}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--year", type=int, required=True)
    args = ap.parse_args()
    year = str(args.year)

    spark = get_spark(f"silver_partd_{year}")
    batch_id = new_batch_id("silver_partd_")
    print(f"silver Part D {year}")

    for bronze_name, (silver_name, fn) in HANDLERS.items():
        src = table_path("bronze", bronze_name)
        if not delta_exists(spark, src):
            print(f"  [{silver_name}] no bronze table - skipped")
            continue
        df = read_delta(spark, src).filter(F.col(PARTITION_KEY) == year)
        n_in = df.count()
        if n_in == 0:
            print(f"  [{silver_name}] nothing for {year} - skipped")
            continue

        out = unpivot_spending(df, year) if fn is None else fn(df)
        out = (out.withColumn(PARTITION_KEY, F.lit(year))
                  .withColumn("_silver_load_ts", F.current_timestamp()))

        write_delta_partition(out, table_path("silver", silver_name),
                              PARTITION_KEY, year, merge_schema=True)
        n_out = out.count()
        print(f"  [{silver_name}] {n_in:,} bronze -> {n_out:,} silver")

        values = {"rows_in": n_in, "rows_out": n_out}
        if silver_name == "partd_prescriber_drug":
            supp = out.filter(F.col("benes_suppressed")).count()
            values["benes_suppressed_rows"] = supp
            values["benes_suppressed_pct"] = round(100.0 * supp / n_out, 4) if n_out else 0.0
            print(f"       beneficiary count suppressed on {supp:,} rows "
                  f"({100.0*supp/n_out:.2f}%) - by CMS design, not missing data")
        if silver_name == "partd_spending":
            values["distinct_manufacturers"] = out.select("manufacturer_match_key").distinct().count()

        record(
            spark,
            run_id=batch_id, layer="silver", stage="conform",
            table_name=silver_name, partition_scope=f"{PARTITION_KEY}={year}",
            values=values,
        )

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
