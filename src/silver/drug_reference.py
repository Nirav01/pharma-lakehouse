"""Conform an NDC Directory snapshot into the drug reference table.

Usage:
    python src/silver/drug_reference.py --snapshot-date 2026-08-27

This is what FAERS drug names get matched against, and what dim_drug is built
from. One row per product_ndc per snapshot.

Three fields need explaining:

`marketing_end_date` is absent from most records rather than null - openFDA only
emits it once a product has actually stopped being marketed. That absence is the
signal SCD2 needs, so it is selected defensively and kept nullable rather than
defaulted.

`route` and `pharm_class` arrive as JSON arrays. Only the first route is
promoted to a scalar column for joining; the full array is kept alongside it, so
nothing is lost by the simplification.

`rxcui` is dug out of the nested openfda block. It matters because RxNav
approximate matching returns an rxcui, so having it here lets a fuzzy FAERS
match land on a real NDC product rather than dangling as a bare concept id.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

from src.common.io import (
    delta_exists, new_batch_id, read_delta, table_path, write_delta_partition,
)
from src.common.metrics import record
from src.common.spark import get_spark
from src.silver.normalise import (
    basic_clean, drug_fallback_key, drug_match_key, manufacturer_match_key,
)

PARTITION_KEY = "_snapshot_date"


def first_of_json_array(col):
    """Pull the first element out of a JSON array held as a string."""
    parsed = F.from_json(col, ArrayType(StringType()))
    return F.element_at(parsed, 1)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--snapshot-date", help="default: all snapshots in bronze")
    args = ap.parse_args()

    spark = get_spark("silver_drug_reference")
    batch_id = new_batch_id("drugref_")

    src = table_path("bronze", "ndc")
    if not delta_exists(spark, src):
        print("bronze.ndc missing - run src/bronze/land_ndc.py first", file=sys.stderr)
        spark.stop()
        return 1

    bronze = read_delta(spark, src)
    snapshots = ([args.snapshot_date] if args.snapshot_date else
                 [r[0] for r in bronze.select(PARTITION_KEY).distinct().collect()])

    print(f"silver drug_reference, snapshots: {sorted(snapshots)}")

    for snap in sorted(snapshots):
        df = bronze.filter(F.col(PARTITION_KEY) == snap)

        # marketing_end_date is only present once a product stops being
        # marketed, so it may be missing from the schema entirely.
        end_date = (F.col("marketing_end_date") if "marketing_end_date" in df.columns
                    else F.lit(None).cast("string"))

        out = (
            df.select(
                F.col("product_ndc"),
                F.col("brand_name"),
                F.col("generic_name"),
                F.col("labeler_name"),
                F.col("dosage_form"),
                F.col("marketing_category"),
                F.col("product_type"),
                F.col("application_number"),
                F.col("marketing_start_date"),
                end_date.alias("marketing_end_date"),
                # Kept because product_ndc is NOT unique in this file: 137,468
                # rows carry only 135,042 distinct NDCs, because a product can
                # have several SPL (labelling) versions. These give the SCD2
                # build a deterministic way to choose one.
                F.col("spl_id"),
                F.col("product_id"),
                F.col("route").alias("route_json"),
                F.col("pharm_class").alias("pharm_class_json"),
                F.col("openfda").alias("openfda_json"),
                F.col(PARTITION_KEY),
                F.col("_file_hash"),
                F.col("_batch_id").alias("_bronze_batch_id"),
            )
            .withColumn("route", first_of_json_array(F.col("route_json")))
            # The rxcui link that lets an RxNav fuzzy match resolve to a product.
            .withColumn(
                "rxcui",
                F.element_at(
                    F.from_json(F.get_json_object(F.col("openfda_json"), "$.rxcui"),
                                ArrayType(StringType())),
                    1,
                ),
            )
            # Match keys are computed here, once, so the FAERS side and the
            # reference side are guaranteed to be normalised by identical code.
            # Normalising them in two places is how a match rate silently rots.
            .withColumn("brand_key", drug_match_key(F.col("brand_name")))
            .withColumn("generic_key", drug_match_key(F.col("generic_name")))
            .withColumn("brand_fallback_key", drug_fallback_key(F.col("brand_name")))
            .withColumn("generic_fallback_key", drug_fallback_key(F.col("generic_name")))
            .withColumn("labeler_key", manufacturer_match_key(F.col("labeler_name")))
            .withColumn("labeler_clean", basic_clean(F.col("labeler_name")))
            .withColumn("_silver_load_ts", F.current_timestamp())
        )

        tgt = table_path("silver", "drug_reference")
        write_delta_partition(out, tgt, PARTITION_KEY, snap, merge_schema=True)

        n = out.count()
        n_ndc = out.select("product_ndc").distinct().count()
        n_labeler = out.select("labeler_key").distinct().count()
        n_labeler_raw = out.select("labeler_name").distinct().count()
        n_ended = out.filter(F.col("marketing_end_date").isNotNull()).count()

        print(f"  [{snap}] {n:,} rows, {n_ndc:,} distinct product_ndc")
        print(f"           manufacturers: {n_labeler_raw:,} raw -> {n_labeler:,} normalised")
        print(f"           products with a marketing_end_date: {n_ended:,}")

        record(
            spark,
            run_id=batch_id, layer="silver", stage="drug_reference",
            table_name="drug_reference", partition_scope=f"{PARTITION_KEY}={snap}",
            values={
                "rows_out": n,
                "distinct_product_ndc": n_ndc,
                "manufacturers_raw": n_labeler_raw,
                "manufacturers_normalised": n_labeler,
                "manufacturer_collapse_pct": round(
                    100.0 * (n_labeler_raw - n_labeler) / n_labeler_raw, 4)
                if n_labeler_raw else 0.0,
                "products_marketing_ended": n_ended,
            },
        )

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
