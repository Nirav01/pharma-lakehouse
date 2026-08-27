"""Build the gold facts.

Usage:
    python src/gold/build_facts.py
    python src/gold/build_facts.py --only fact_adverse_event_drug

Grain is declared before anything else, because it is the first thing anyone
asks and the thing that is expensive to get wrong:

  fact_adverse_event_drug   one row per case (latest surviving version) per
                            reported drug. NOT per DRUG file row: FAERS carries
                            one row per dose regimen, so a drug reported with
                            two routes occupies two source rows and one fact row
  fact_prescriber_drug_year one row per prescriber NPI per drug per data year
  fact_drug_spend_year      one row per drug per manufacturer per year

Note what the second one is *not* called. CMS aggregates Part D before
publishing it, so there is no claim-level row available anywhere in public data.
Calling it fact_prescription_claim would read better and would be a lie about
the grain.

Every foreign key is non-null. Anything that fails to resolve gets the -1
unknown member rather than a null or a dropped row, which is what lets DQ09
demand zero orphans as a hard rule.

The drug join is the interesting one. dim_drug is type 2, so the join has to
pick the version that was current *when the event happened*, not the version
current now:

    ON  f.product_ndc = d.product_ndc
    AND f.event_date >= d.valid_from
    AND f.event_date <  d.valid_to

An event with no resolvable date cannot do that, so it falls back to the current
version and is flagged. Silently using the current version for everything would
defeat the entire point of having built an SCD2 dimension.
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
from src.gold.keys import UNKNOWN_KEY, surrogate_key

# FAERS outcome codes that make a report serious, per the FAERS data dictionary.
# OT ("other") deliberately excluded: it is the catch-all and counting it as
# serious would inflate the serious share substantially.
SERIOUS_CODES = ["DE", "LT", "HO", "DS", "CA", "RI"]


def _resolve_drug_key(events: DataFrame, dim_drug: DataFrame) -> DataFrame:
    """Attach drug_key using the SCD2 validity window, falling back to current."""
    d = dim_drug.filter(F.col("drug_key") != UNKNOWN_KEY).select(
        F.col("product_ndc").alias("d_ndc"),
        F.col("drug_key").alias("d_key"),
        F.col("valid_from").alias("d_from"),
        F.col("valid_to").alias("d_to"),
        F.col("is_current").alias("d_current"),
    )

    # Version current at the event date.
    as_of = (
        events.join(
            d,
            (F.col("product_ndc") == F.col("d_ndc"))
            & F.col("event_date").isNotNull()
            & (F.col("event_date") >= F.col("d_from"))
            & (F.col("event_date") < F.col("d_to")),
            "left",
        )
        .withColumnRenamed("d_key", "drug_key_asof")
        .drop("d_ndc", "d_from", "d_to", "d_current")
    )

    # Fallback: the currently-current version, used only where the as-of join
    # found nothing (no event date, or an event predating the first snapshot).
    cur = d.filter(F.col("d_current")).select(
        F.col("d_ndc").alias("c_ndc"), F.col("d_key").alias("drug_key_current"))

    return (
        as_of.join(cur, F.col("product_ndc") == F.col("c_ndc"), "left")
        .withColumn(
            "drug_key_resolution",
            F.when(F.col("drug_key_asof").isNotNull(), F.lit("as_of_event_date"))
            .when(F.col("drug_key_current").isNotNull(), F.lit("current_version_fallback"))
            .otherwise(F.lit("unmatched")),
        )
        .withColumn(
            "drug_key",
            F.coalesce(F.col("drug_key_asof"), F.col("drug_key_current"),
                       F.lit(UNKNOWN_KEY)),
        )
        .drop("c_ndc", "drug_key_asof", "drug_key_current")
    )


def build_adverse_event_drug(spark: SparkSession) -> DataFrame | None:
    demo_p = table_path("silver", "faers_demo")
    drug_p = table_path("silver", "faers_drug")
    map_p = table_path("silver", "drug_name_map")
    dim_p = table_path("gold", "dim_drug")
    for p in (demo_p, drug_p, dim_p):
        if not delta_exists(spark, p):
            print(f"  missing {p}", file=sys.stderr)
            return None

    demo = read_delta(spark, demo_p).select(
        "primaryid", "caseid", "caseversion", "event_date", "event_date_precision",
        "event_date_raw", "event_month", "reporter_country", "occr_country",
        "sex", "age", "age_cod", "rept_cod",
    )

    # Joining drug to demo on primaryid is what filters to surviving case
    # versions: only the winning primaryid exists in silver.faers_demo, so a
    # superseded version's drug rows simply do not join.
    #
    # The collapse below is not incidental - it is the grain of this fact.
    #
    # I originally declared the grain as one row per case per drug_seq and was
    # wrong. DQ15 caught it: 216,810 violations. FAERS DRUG carries one row per
    # *dose regimen*, so the same drug on the same case appears once per route
    # or dosing variant reported:
    #
    #   251250988$25125098$1$PS$LYRICA$PREGABALIN$1$Oral$1 dosage form, bid
    #   251250988$25125098$1$PS$LYRICA$PREGABALIN$1$Topical$1 dosage form, bid
    #
    # Same case, same drug_seq, same drug, different route. Keeping both rows
    # would count one reported drug twice in any "events involving drug X"
    # question, which is what this fact exists to answer. So the regimens are
    # collapsed to one row per reported drug and the variants are kept as
    # arrays rather than discarded - nothing is lost, and
    # source_regimen_rows records how many collapsed.
    drugs = (
        read_delta(spark, drug_p)
        .groupBy("primaryid", "caseid", "drug_seq")
        .agg(
            F.first("role_cod", ignorenulls=True).alias("role_cod"),
            F.first("drugname", ignorenulls=True).alias("drugname"),
            F.first("prod_ai", ignorenulls=True).alias("prod_ai"),
            F.first("nda_num", ignorenulls=True).alias("nda_num"),
            F.array_sort(F.collect_set("route")).alias("routes"),
            F.array_sort(F.collect_set("dose_form")).alias("dose_forms"),
            F.array_sort(F.collect_set(
                F.concat_ws(" ", F.col("dose_amt"), F.col("dose_unit"))
            )).alias("dose_variants"),
            F.count("*").alias("source_regimen_rows"),
        )
    )

    events = drugs.join(demo, ["primaryid", "caseid"], "inner")

    # seriousness, from the outcome codes attached to the same case version
    outc_p = table_path("silver", "faers_outc")
    if delta_exists(spark, outc_p):
        outc = (
            read_delta(spark, outc_p)
            .select("primaryid", F.upper(F.trim(F.col("outc_cod"))).alias("outc_cod"))
            .groupBy("primaryid")
            .agg(F.array_sort(F.collect_set("outc_cod")).alias("outcome_codes"))
            .withColumn(
                "is_serious",
                F.arrays_overlap(F.col("outcome_codes"),
                                 F.array(*[F.lit(c) for c in SERIOUS_CODES])),
            )
            .withColumn("is_death", F.array_contains(F.col("outcome_codes"), F.lit("DE")))
        )
        events = events.join(outc, "primaryid", "left")
    else:
        events = (events
                  .withColumn("outcome_codes", F.array().cast("array<string>"))
                  .withColumn("is_serious", F.lit(None).cast("boolean"))
                  .withColumn("is_death", F.lit(None).cast("boolean")))

    events = (events
              .withColumn("is_serious", F.coalesce(F.col("is_serious"), F.lit(False)))
              .withColumn("is_death", F.coalesce(F.col("is_death"), F.lit(False))))

    # reaction count per case version, a genuinely additive measure
    reac_p = table_path("silver", "faers_reac")
    if delta_exists(spark, reac_p):
        reac = (read_delta(spark, reac_p).groupBy("primaryid")
                .agg(F.count("*").alias("reaction_count")))
        events = events.join(reac, "primaryid", "left")
    else:
        events = events.withColumn("reaction_count", F.lit(None).cast("long"))

    # drug name -> product_ndc
    if delta_exists(spark, map_p):
        name_map = read_delta(spark, map_p).select(
            F.col("drugname").alias("m_name"),
            F.col("product_ndc"),
            F.col("match_method"),
        )
        events = (events.join(name_map, F.col("drugname") == F.col("m_name"), "left")
                  .drop("m_name"))
    else:
        events = (events.withColumn("product_ndc", F.lit(None).cast("string"))
                  .withColumn("match_method", F.lit("no_map_built")))

    dim_drug = read_delta(spark, dim_p)
    events = _resolve_drug_key(events, dim_drug)

    fact = (
        events
        .withColumn("date_key", F.coalesce(
            F.date_format(F.col("event_date"), "yyyyMMdd").cast("int"),
            F.lit(UNKNOWN_KEY)))
        .withColumn("adverse_event_key",
                    surrogate_key("caseid", "drug_seq"))
        .withColumn("match_method", F.coalesce(F.col("match_method"), F.lit("unmatched")))
        .withColumn("_gold_load_ts", F.current_timestamp())
        .select(
            "adverse_event_key", "caseid", "primaryid", "caseversion", "drug_seq",
            "drug_key", "date_key", "drug_key_resolution", "match_method",
            "product_ndc", "drugname", "prod_ai", "role_cod",
            "routes", "dose_forms", "dose_variants", "source_regimen_rows",
            "event_date", "event_date_precision", "event_date_raw",
            "event_month",
            "reporter_country", "occr_country", "sex", "age", "age_cod", "rept_cod",
            "is_serious", "is_death", "outcome_codes", "reaction_count",
            "_gold_load_ts",
        )
    )
    return fact


def build_prescriber_drug_year(spark: SparkSession) -> DataFrame | None:
    src = table_path("silver", "partd_prescriber_drug")
    if not delta_exists(spark, src):
        return None
    df = read_delta(spark, src)

    dim_presc = (read_delta(spark, table_path("gold", "dim_prescriber"))
                 .select(F.col("npi").alias("p_npi"),
                         F.col("prescriber_key"))) \
        if delta_exists(spark, table_path("gold", "dim_prescriber")) else None

    out = df
    if dim_presc is not None:
        out = (out.join(dim_presc, F.col("prscrbr_npi") == F.col("p_npi"), "left")
               .drop("p_npi"))
    else:
        out = out.withColumn("prescriber_key", F.lit(UNKNOWN_KEY))

    # Drug resolution here is on the CMS brand/generic name, which is already
    # clean - this is not free text, so it does not need the FAERS ladder.
    map_p = table_path("silver", "drug_name_map")
    if delta_exists(spark, map_p):
        m = (read_delta(spark, map_p)
             .select(F.col("match_key").alias("m_key"), F.col("product_ndc"))
             .filter(F.col("product_ndc").isNotNull())
             .dropDuplicates(["m_key"]))
        out = out.join(m, F.col("brnd_name_key") == F.col("m_key"), "left").drop("m_key")
    else:
        out = out.withColumn("product_ndc", F.lit(None).cast("string"))

    dim_p = table_path("gold", "dim_drug")
    if delta_exists(spark, dim_p):
        cur = (read_delta(spark, dim_p)
               .filter(F.col("is_current") & (F.col("drug_key") != UNKNOWN_KEY))
               .select(F.col("product_ndc").alias("d_ndc"), F.col("drug_key")))
        out = (out.join(cur, F.col("product_ndc") == F.col("d_ndc"), "left")
               .drop("d_ndc"))
    else:
        out = out.withColumn("drug_key", F.lit(UNKNOWN_KEY))

    return (
        out
        .withColumn("prescriber_key", F.coalesce(F.col("prescriber_key"), F.lit(UNKNOWN_KEY)))
        .withColumn("drug_key", F.coalesce(F.col("drug_key"), F.lit(UNKNOWN_KEY)))
        .withColumn("data_year", F.col("_data_year").cast("int"))
        .withColumn("prescriber_drug_year_key",
                    surrogate_key("prscrbr_npi", "brnd_name", "gnrc_name", "_data_year"))
        .withColumn("_gold_load_ts", F.current_timestamp())
        .select(
            "prescriber_drug_year_key", "prescriber_key", "drug_key", "data_year",
            "prscrbr_npi", "brnd_name", "gnrc_name", "product_ndc",
            "tot_clms", "tot_30day_fills", "tot_day_suply", "tot_drug_cst",
            "tot_benes", "benes_suppressed",
            "ge65_tot_clms", "ge65_tot_drug_cst", "ge65_tot_benes",
            "_gold_load_ts",
        )
    )


def build_drug_spend_year(spark: SparkSession) -> DataFrame | None:
    src = table_path("silver", "partd_spending")
    if not delta_exists(spark, src):
        return None
    df = read_delta(spark, src)

    dim_m = table_path("gold", "dim_manufacturer")
    if delta_exists(spark, dim_m):
        # Both sides are aliased before the join. silver carries the natural
        # match key and gold carries the surrogate, and letting either keep an
        # unqualified name that exists on the other side is what produced
        # AMBIGUOUS_REFERENCE here the first time.
        m = (read_delta(spark, dim_m)
             .select(F.col("manufacturer_key_nat").alias("m_nat"),
                     F.col("manufacturer_key").alias("m_key")))
        df = (df.join(m, F.col("manufacturer_match_key") == F.col("m_nat"), "left")
              .withColumn("manufacturer_key", F.col("m_key"))
              .drop("m_nat", "m_key"))
    else:
        df = df.withColumn("manufacturer_key", F.lit(UNKNOWN_KEY))

    return (
        df
        .withColumn("manufacturer_key", F.coalesce(F.col("manufacturer_key"), F.lit(UNKNOWN_KEY)))
        .withColumn("spend_year", F.col("spend_year").cast("int"))
        .withColumn("drug_spend_year_key",
                    surrogate_key("brnd_name", "gnrc_name", "mftr_name", "spend_year"))
        .withColumn("_gold_load_ts", F.current_timestamp())
        .select(
            "drug_spend_year_key", "manufacturer_key", "spend_year",
            "brnd_name", "gnrc_name", "mftr_name", "tot_mftr",
            "total_spending", "total_dosage_units", "total_claims",
            "total_beneficiaries", "avg_spend_per_dosage_unit",
            "avg_spend_per_claim", "avg_spend_per_beneficiary", "outlier_flag",
            "_gold_load_ts",
        )
    )


BUILDERS = {
    "fact_adverse_event_drug": (build_adverse_event_drug, "event_month"),
    "fact_prescriber_drug_year": (build_prescriber_drug_year, "data_year"),
    "fact_drug_spend_year": (build_drug_spend_year, None),
}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--only", help="comma separated subset")
    args = ap.parse_args()
    wanted = list(BUILDERS) if not args.only else [k.strip() for k in args.only.split(",")]

    spark = get_spark("gold_build_facts")
    batch_id = new_batch_id("facts_")
    print("gold facts")

    for name in wanted:
        fn, part = BUILDERS[name]
        df = fn(spark)
        if df is None:
            print(f"  [{name}] source missing - skipped")
            continue
        write_delta_full(df, table_path("gold", name), partition_by=part,
                         merge_schema=True)
        n = df.count()
        print(f"  [{name}] {n:,} rows" + (f", partitioned by {part}" if part else ""))

        values = {"rows": n}
        if name == "fact_adverse_event_drug":
            unknown = df.filter(F.col("drug_key") == UNKNOWN_KEY).count()
            asof = df.filter(F.col("drug_key_resolution") == "as_of_event_date").count()
            values.update({
                "rows_unknown_drug": unknown,
                "unknown_drug_pct": round(100.0 * unknown / n, 4) if n else 0.0,
                "rows_resolved_as_of_event_date": asof,
                "distinct_cases": df.select("caseid").distinct().count(),
                "serious_rows": df.filter(F.col("is_serious")).count(),
            })
            print(f"       unknown drug_key on {unknown:,} rows "
                  f"({100.0*unknown/n:.2f}%) - kept, not dropped")
        record(spark, run_id=batch_id, layer="gold", stage="fact",
               table_name=name, partition_scope="all", values=values)

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
