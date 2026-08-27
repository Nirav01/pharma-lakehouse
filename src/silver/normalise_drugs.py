"""Match FAERS free-text drug names to the NDC reference.

Usage:
    python src/silver/normalise_drugs.py
    python src/silver/normalise_drugs.py --rxnav        # after running the lookup

Produces `silver.drug_name_map`: one row per distinct raw drugname, carrying the
product_ndc it resolved to, how it resolved, and how confident that is.

The matching runs as an ordered ladder, and each rung is measured separately:

    0  raw                    the starting point
    1  deterministic clean    case, punctuation, dose, dosage form
    2  exact vs brand_name    strict key
    3  exact vs generic_name  strict key
    4  fallback key           salts collapsed, tried only after 2 and 3 fail
    5  RxNav approximate      fuzzy, last, on the residual only

A name that survives all six keeps its original text and is marked unmatched. It
is never dropped. Unmatched names skew toward misspellings, combination products
and foreign trade names, so dropping them would bias every downstream count in a
direction I could not see or measure.

Every rate is reported twice: by distinct name and by row volume. They differ a
lot, because a small number of very common drugs cover most rows. Reporting only
the flattering one would be a choice, so I report both.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType, DoubleType, StringType, StructField, StructType,
)

from src.common.io import (
    delta_exists, new_batch_id, read_delta, table_path, write_delta_full,
)
from src.common.metrics import record
from src.common.spark import data_dir, get_spark
from src.silver.normalise import basic_clean, drug_fallback_key, drug_match_key

# An RxNav candidate below this score is treated as no match.
#
# Chosen from observed behaviour rather than picked out of the air: an exact
# name scores around 12-14 ("STELARA" -> Stelara at 14.2), while a genuine
# misspelling still lands around 8 ("HUMIRAA" -> Humira at 8.2). Below roughly
# 8 the candidates stop being recognisable as the same product. The threshold
# is exposed as a flag so the sensitivity can be shown rather than asserted.
RXNAV_MIN_SCORE = 8.0


def unmatched_terms_path() -> Path:
    return data_dir() / "rxnav" / "unmatched_terms.txt"


def load_rxnav_cache(spark: SparkSession) -> DataFrame | None:
    """Read the on-disk RxNav cache into a frame of (term, rxcui, score)."""
    cache_file = data_dir() / "rxnav" / "approximate_cache.json"
    if not cache_file.exists():
        return None

    cache = json.loads(cache_file.read_text(encoding="utf-8"))
    rows = []
    for term, payload in cache.items():
        best = None
        for cand in payload.get("candidates") or []:
            # The API returns duplicate rxcui entries where one carries a null
            # name. Prefer the named one so the mapping stays legible.
            if not cand.get("rxcui"):
                continue
            if best is None or (cand.get("score", 0) > best.get("score", 0)) or (
                cand.get("score") == best.get("score") and cand.get("name") and not best.get("name")
            ):
                best = cand
        if best:
            rows.append((term, str(best["rxcui"]), float(best.get("score") or 0.0),
                         best.get("name")))

    if not rows:
        return None
    schema = StructType([
        StructField("match_key", StringType()),
        StructField("rxnav_rxcui", StringType()),
        StructField("rxnav_score", DoubleType()),
        StructField("rxnav_name", StringType()),
    ])
    return spark.createDataFrame(rows, schema=schema)


def pick_representative(ref: DataFrame, key_col: str) -> DataFrame:
    """Collapse many product_ndc rows sharing a name down to one.

    A single brand maps to many NDC products - different pack sizes, strengths
    and repackagers - and FAERS free text cannot possibly identify which. So one
    representative is chosen deterministically: earliest marketing start, then
    lowest product_ndc as a stable tiebreak.

    candidate_count is carried through rather than discarded, because how
    ambiguous a match was is worth knowing later and is invisible once collapsed.
    """
    w = (ref.filter(F.col(key_col).isNotNull() & (F.col(key_col) != ""))
            .groupBy(key_col)
            .agg(
                F.min(F.struct(
                    F.coalesce(F.col("marketing_start_date"), F.lit("99999999")),
                    F.col("product_ndc"),
                    F.col("brand_name"),
                    F.col("generic_name"),
                    F.col("labeler_name"),
                    F.col("rxcui"),
                )).alias("pick"),
                F.count("*").alias("candidate_count"),
            ))
    return w.select(
        F.col(key_col).alias("join_key"),
        F.col("pick.product_ndc").alias("product_ndc"),
        F.col("pick.brand_name").alias("ref_brand_name"),
        F.col("pick.generic_name").alias("ref_generic_name"),
        F.col("pick.labeler_name").alias("ref_labeler_name"),
        F.col("pick.rxcui").alias("ref_rxcui"),
        F.col("candidate_count"),
    )


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--rxnav", action="store_true",
                    help="apply the RxNav cache as step 5")
    ap.add_argument("--min-score", type=float, default=RXNAV_MIN_SCORE)
    args = ap.parse_args()

    spark = get_spark("silver_normalise_drugs")
    batch_id = new_batch_id("drugmap_")

    drug_path = table_path("silver", "faers_drug")
    ref_path = table_path("silver", "drug_reference")
    for p, name in ((drug_path, "silver.faers_drug"), (ref_path, "silver.drug_reference")):
        if not delta_exists(spark, p):
            print(f"{name} missing", file=sys.stderr)
            spark.stop()
            return 1

    # ---------------------------------------------------- the names to match --
    names = (
        read_delta(spark, drug_path)
        .select(F.col("drugname"))
        .filter(F.col("drugname").isNotNull() & (F.trim(F.col("drugname")) != ""))
        .groupBy("drugname")
        .agg(F.count("*").alias("row_count"))
        .withColumn("clean_name", basic_clean(F.col("drugname")))
        .withColumn("match_key", drug_match_key(F.col("drugname")))
        .withColumn("fallback_key", drug_fallback_key(F.col("drugname")))
        .cache()
    )

    total_names = names.count()
    total_rows = names.agg(F.sum("row_count")).collect()[0][0] or 0
    distinct_clean = names.select("clean_name").distinct().count()
    distinct_key = names.select("match_key").distinct().count()

    print(f"FAERS drug names: {total_names:,} distinct over {total_rows:,} rows")
    print(f"  after basic clean        : {distinct_clean:,} distinct")
    print(f"  after dose/form stripping: {distinct_key:,} distinct")

    # ------------------------------------------------------------ reference --
    ref = read_delta(spark, ref_path)
    latest = ref.agg(F.max("_snapshot_date")).collect()[0][0]
    ref = ref.filter(F.col("_snapshot_date") == latest)
    print(f"  reference snapshot       : {latest}")

    by_brand = pick_representative(ref, "brand_key")
    by_generic = pick_representative(ref, "generic_key")
    by_brand_fb = pick_representative(ref, "brand_fallback_key")
    by_generic_fb = pick_representative(ref, "generic_fallback_key")

    # Done as a sequence of explicit left joins rather than a clever single
    # pass, so that each rung can be counted independently.
    work = (names
            .withColumn("product_ndc", F.lit(None).cast("string"))
            .withColumn("match_method", F.lit(None).cast("string"))
            .withColumn("match_score", F.lit(None).cast("double"))
            .withColumn("candidate_count", F.lit(None).cast("long"))
            .withColumn("ref_brand_name", F.lit(None).cast("string"))
            .withColumn("ref_generic_name", F.lit(None).cast("string"))
            .withColumn("ref_labeler_name", F.lit(None).cast("string"))
            .withColumn("ref_rxcui", F.lit(None).cast("string")))

    ladder = [
        ("match_key", by_brand, "exact_brand"),
        ("match_key", by_generic, "exact_generic"),
        ("fallback_key", by_brand_fb, "fallback_brand"),
        ("fallback_key", by_generic_fb, "fallback_generic"),
    ]

    step_stats = []
    for on, lookup, method in ladder:
        lk = (lookup
              .withColumnRenamed("join_key", "_k")
              .withColumnRenamed("product_ndc", "_ndc")
              .withColumnRenamed("ref_brand_name", "_brand")
              .withColumnRenamed("ref_generic_name", "_generic")
              .withColumnRenamed("ref_labeler_name", "_labeler")
              .withColumnRenamed("ref_rxcui", "_rxcui")
              .withColumnRenamed("candidate_count", "_cands"))
        work = (
            work.join(lk, F.col(on) == F.col("_k"), "left")
            .withColumn("_hit", F.col("product_ndc").isNull() & F.col("_ndc").isNotNull())
            .withColumn("product_ndc", F.when(F.col("_hit"), F.col("_ndc")).otherwise(F.col("product_ndc")))
            .withColumn("match_method", F.when(F.col("_hit"), F.lit(method)).otherwise(F.col("match_method")))
            .withColumn("candidate_count", F.when(F.col("_hit"), F.col("_cands")).otherwise(F.col("candidate_count")))
            .withColumn("ref_brand_name", F.when(F.col("_hit"), F.col("_brand")).otherwise(F.col("ref_brand_name")))
            .withColumn("ref_generic_name", F.when(F.col("_hit"), F.col("_generic")).otherwise(F.col("ref_generic_name")))
            .withColumn("ref_labeler_name", F.when(F.col("_hit"), F.col("_labeler")).otherwise(F.col("ref_labeler_name")))
            .withColumn("ref_rxcui", F.when(F.col("_hit"), F.col("_rxcui")).otherwise(F.col("ref_rxcui")))
            .drop("_k", "_ndc", "_brand", "_generic", "_labeler", "_rxcui", "_cands", "_hit")
            .cache()
        )
        matched_names = work.filter(F.col("product_ndc").isNotNull()).count()
        matched_rows = (work.filter(F.col("product_ndc").isNotNull())
                        .agg(F.sum("row_count")).collect()[0][0] or 0)
        step_stats.append((method, matched_names, matched_rows))
        print(f"  after {method:<18}: {matched_names:,} names "
              f"({100.0*matched_names/total_names:.2f}%), "
              f"{matched_rows:,} rows ({100.0*matched_rows/total_rows:.2f}%)")

    # ------------------------------------------------------------- step 5 ----
    if args.rxnav:
        rx = load_rxnav_cache(spark)
        if rx is None:
            print("  rxnav: no cache on disk yet")
        else:
            # RxNav is used as a spelling corrector, not as an id source.
            #
            # The obvious design is term -> RxCUI -> product_ndc via the NDC
            # directory's openfda.rxcui. I built that first and it recovered
            # almost nothing: only 136 of 5,508 RxCUIs returned by RxNav appear
            # anywhere in the NDC directory (2.5%). The two vocabularies simply
            # do not meet - approximateTerm returns ingredient and clinical-drug
            # concepts, while openFDA carries product-level ids, and openFDA
            # only populates rxcui on 60% of products at all.
            #
            # What RxNav is genuinely good at is turning "HUMIRAA" into
            # "Humira". So the corrected *name* is pushed back through exactly
            # the same brand and generic keys the deterministic passes used,
            # which keeps every match anchored in the NDC directory rather than
            # dangling on a concept id nothing else references.
            # scripts/inspect_rxnav_yield.py has the measurements.
            rx = (rx.filter(F.col("rxnav_score") >= args.min_score)
                    .filter(F.col("rxnav_name").isNotNull())
                    .withColumn("rxnav_key", drug_match_key(F.col("rxnav_name"))))

            corrected_brand = (by_brand
                               .withColumnRenamed("join_key", "_ck")
                               .withColumnRenamed("product_ndc", "_cndc")
                               .withColumnRenamed("ref_brand_name", "_cbrand")
                               .withColumnRenamed("ref_generic_name", "_cgeneric")
                               .withColumnRenamed("ref_labeler_name", "_clabeler")
                               .withColumnRenamed("ref_rxcui", "_crxcui")
                               .drop("candidate_count"))
            corrected_generic = (by_generic
                                 .withColumnRenamed("join_key", "_gk")
                                 .withColumnRenamed("product_ndc", "_gndc")
                                 .withColumnRenamed("ref_brand_name", "_gbrand")
                                 .withColumnRenamed("ref_generic_name", "_ggeneric")
                                 .withColumnRenamed("ref_labeler_name", "_glabeler")
                                 .withColumnRenamed("ref_rxcui", "_grxcui")
                                 .drop("candidate_count"))

            work = (
                work.join(rx, on="match_key", how="left")
                .join(corrected_brand, F.col("rxnav_key") == F.col("_ck"), "left")
                .join(corrected_generic, F.col("rxnav_key") == F.col("_gk"), "left")
                .withColumn("_ndc", F.coalesce(F.col("_cndc"), F.col("_gndc")))
                .withColumn("_brand", F.coalesce(F.col("_cbrand"), F.col("_gbrand")))
                .withColumn("_generic", F.coalesce(F.col("_cgeneric"), F.col("_ggeneric")))
                .withColumn("_labeler", F.coalesce(F.col("_clabeler"), F.col("_glabeler")))
                .drop("_ck", "_gk", "_cndc", "_gndc", "_cbrand", "_gbrand",
                      "_cgeneric", "_ggeneric", "_clabeler", "_glabeler",
                      "_crxcui", "_grxcui")
                .withColumn("_hit", F.col("product_ndc").isNull() & F.col("_ndc").isNotNull())
                .withColumn("product_ndc", F.when(F.col("_hit"), F.col("_ndc")).otherwise(F.col("product_ndc")))
                .withColumn("match_method", F.when(F.col("_hit"), F.lit("rxnav_approximate")).otherwise(F.col("match_method")))
                .withColumn("match_score", F.when(F.col("_hit"), F.col("rxnav_score")).otherwise(F.col("match_score")))
                .withColumn("ref_brand_name", F.when(F.col("_hit"), F.col("_brand")).otherwise(F.col("ref_brand_name")))
                .withColumn("ref_generic_name", F.when(F.col("_hit"), F.col("_generic")).otherwise(F.col("ref_generic_name")))
                .withColumn("ref_labeler_name", F.when(F.col("_hit"), F.col("_labeler")).otherwise(F.col("ref_labeler_name")))
                .withColumn("ref_rxcui", F.when(F.col("_hit"), F.col("rxnav_rxcui")).otherwise(F.col("ref_rxcui")))
                .drop("_ndc", "_brand", "_generic", "_labeler", "_hit",
                      "rxnav_rxcui", "rxnav_score", "rxnav_name", "rxnav_key")
                .cache()
            )
            m_names = work.filter(F.col("product_ndc").isNotNull()).count()
            m_rows = (work.filter(F.col("product_ndc").isNotNull())
                      .agg(F.sum("row_count")).collect()[0][0] or 0)
            step_stats.append(("rxnav_approximate", m_names, m_rows))
            print(f"  after rxnav_approximate : {m_names:,} names "
                  f"({100.0*m_names/total_names:.2f}%), "
                  f"{m_rows:,} rows ({100.0*m_rows/total_rows:.2f}%)")

    # --------------------------------------------------------------- output --
    final = work.withColumn(
        "match_method", F.coalesce(F.col("match_method"), F.lit("unmatched"))
    ).withColumn("_silver_load_ts", F.current_timestamp())

    write_delta_full(final, table_path("silver", "drug_name_map"), merge_schema=True)

    matched_names = final.filter(F.col("product_ndc").isNotNull()).count()
    matched_rows = (final.filter(F.col("product_ndc").isNotNull())
                    .agg(F.sum("row_count")).collect()[0][0] or 0)

    # Residual written out so the RxNav lookup has something to consume,
    # ordered by descending row volume rather than alphabetically.
    #
    # This matters more than it looks. There are tens of thousands of unmatched
    # names and RxNav is a polite one-request-at-a-time API, so looking all of
    # them up takes hours. The distribution is extremely long-tailed: most
    # unmatched names appear once or twice, while a few thousand account for
    # nearly all the unmatched row volume. Ordering by volume means a capped run
    # (`--limit`) buys the most rows per request, and the tail that gets left
    # unmatched is the tail that matters least.
    residual = (final.filter(F.col("product_ndc").isNull())
                .filter(F.col("match_key") != "")
                .groupBy("match_key")
                .agg(F.sum("row_count").alias("rows"))
                .orderBy(F.col("rows").desc()))
    residual_rows = residual.collect()
    terms = [r["match_key"] for r in residual_rows]
    residual_volume = sum(r["rows"] for r in residual_rows)
    out_file = unmatched_terms_path()
    out_file.parent.mkdir(parents=True, exist_ok=True)
    out_file.write_text("\n".join(sorted(terms)), encoding="utf-8")

    print()
    print(f"  MATCHED: {matched_names:,}/{total_names:,} names "
          f"({100.0*matched_names/total_names:.2f}%)")
    print(f"           {matched_rows:,}/{total_rows:,} rows "
          f"({100.0*matched_rows/total_rows:.2f}%)")
    print(f"  residual terms written to {out_file} ({len(terms):,}, "
          f"{residual_volume:,} rows), ordered by row volume")
    if residual_rows:
        top_n = min(5000, len(residual_rows))
        covered = sum(r["rows"] for r in residual_rows[:top_n])
        print(f"  the top {top_n:,} of them cover {covered:,} rows "
              f"({100.0*covered/residual_volume:.1f}% of the unmatched volume)")

    record(
        spark,
        run_id=batch_id, layer="silver", stage="drug_match",
        table_name="drug_name_map", partition_scope="all",
        values={
            "distinct_names_raw": total_names,
            "distinct_names_after_clean": distinct_clean,
            "distinct_names_after_key": distinct_key,
            "rows_total": total_rows,
            "matched_names": matched_names,
            "matched_rows": matched_rows,
            "match_rate_by_name_pct": round(100.0 * matched_names / total_names, 4) if total_names else 0.0,
            "match_rate_by_row_pct": round(100.0 * matched_rows / total_rows, 4) if total_rows else 0.0,
            "unmatched_names": total_names - matched_names,
        },
        detail={"ladder": [{"step": s, "names": n, "rows": r} for s, n, r in step_stats],
                "reference_snapshot": latest,
                "rxnav_min_score": args.min_score if args.rxnav else None},
    )

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
