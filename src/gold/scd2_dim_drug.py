"""dim_drug as a slowly changing dimension, type 2.

Usage:
    python src/gold/scd2_dim_drug.py                      # apply every snapshot
    python src/gold/scd2_dim_drug.py --snapshot 2026-08-27

Why type 2 here and type 1 everywhere else: if a product's labeler or marketing
category changes, an adverse event reported in 2024 must still join to what that
product *was* in 2024. Overwriting would silently re-attribute historic events
to whoever owns the product now, and nothing would ever flag it.

## Validity intervals are half-open

A version is valid over `[valid_from, valid_to)` - inclusive of the start,
exclusive of the end. When a row is superseded on date D, the old row's
`valid_to` becomes D and the new row's `valid_from` is also D.

This is deliberate. With inclusive-inclusive intervals the closing row would end
on D-1, which means every "what was true on date D" query has to know whether
your intervals are inclusive, and an off-by-one produces either a gap or an
overlap on exactly one day. Half-open makes the containment test uniformly
`valid_from <= d AND d < valid_to` and makes DQ08's no-overlap assertion
straightforward. The open end is 9999-12-31.

## The two-pass merge

A single MERGE cannot both close an old row and insert its replacement, because
each source row matches at most one target row and can drive only one action.
The standard trick is to stage the changed rows twice: once keyed normally (so
it matches the current row and closes it), and once with a null merge key (so it
cannot match anything and is therefore inserted). Both passes happen inside one
atomic merge.

## Honesty about the snapshots

Type 2 is only meaningful with two snapshots separated by real elapsed time.
With one snapshot on disk this script still runs and is still correct, but it
produces one version per product and no history, which proves nothing. The
`--derive-second` mode builds an as-of view from `marketing_end_date` so the
logic can be exercised and tested - that is a *derived* comparison, clearly
labelled as such in the output and in the metrics, and it is not a substitute
for a real second snapshot.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.common.io import delta_exists, new_batch_id, read_delta, table_path
from src.common.metrics import record
from src.common.spark import get_spark
from src.gold.keys import surrogate_key

OPEN_END = "9999-12-31"

# Attributes whose change creates a new version. Anything not listed here
# overwrites in place, because tracking history costs a row per change and I
# only want to pay that where a fact could be misattributed without it.
TRACKED = [
    "brand_name",
    "generic_name",
    "labeler_name",
    "dosage_form",
    "route",
    "marketing_category",
    "marketing_end_date",
]

CARRIED = ["product_type", "application_number", "marketing_start_date",
           "rxcui", "labeler_key", "brand_key", "generic_key"]


def attr_hash_col() -> "F.Column":
    """Hash of the tracked attributes only.

    Comparing a hash rather than seven columns keeps the merge condition to one
    expression, and means adding a tracked attribute later is a one-line change
    rather than a rewrite of the condition.
    """
    return F.sha2(
        F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<<NULL>>"))
                            for c in TRACKED]),
        256,
    )


def initial_valid_from() -> "F.Column":
    """When the *first* version of a product becomes valid.

    Getting this wrong is subtle and expensive, and I got it wrong first time.

    My initial load set valid_from to the snapshot date. That is what every SCD2
    tutorial shows, and in this context it asserts something false: that no
    product existed before the day I happened to take my first snapshot. Since
    the FAERS events run 2024-2026 and the first snapshot is dated 2026-08-27,
    every single as-of join fell outside the validity window and silently used
    the current-version fallback instead. 19 rows out of 11.8 million resolved
    properly - the SCD2 dimension was technically correct and practically inert.

    The honest opening bound is the product's own marketing start date: that is
    the earliest date the source says this product existed, and I have no
    evidence of any attribute change between then and my first observation. A
    product whose start date is missing or unparseable opens at 1900-01-01,
    which is a sentinel meaning "before any event in this dataset".

    Subsequent snapshots still open at their snapshot date, because there the
    change genuinely was observed between two known points in time.
    """
    parsed = F.to_date(F.col("marketing_start_date"), "yyyyMMdd")
    return F.coalesce(parsed, F.lit("1900-01-01").cast("date"))


def prepare_snapshot(ref: DataFrame, snapshot_date: str,
                     initial: bool = False) -> DataFrame:
    """One row per product_ndc, shaped for the dimension.

    product_ndc is genuinely not unique in the source: 137,468 NDC rows carry
    only 135,042 distinct NDCs, because a product can have several SPL labelling
    versions. Two rows per NDC would create two current rows and break DQ07, so
    one has to be chosen - and it has to be chosen *deterministically*.

    dropDuplicates would not be: it keeps whichever row Spark happens to see
    first, which can differ between runs and would make the whole dimension
    irreproducible. Ordering by spl_id gives the same answer every time.
    """
    cols = [F.col("product_ndc")] + \
           [F.col(c) for c in TRACKED] + \
           [F.col(c) for c in CARRIED]
    dedup_w = Window.partitionBy("product_ndc").orderBy(
        F.col("spl_id").desc_nulls_last(),
        F.col("product_id").desc_nulls_last(),
    )
    return (
        ref.withColumn("_rn", F.row_number().over(dedup_w))
        .filter(F.col("_rn") == 1)
        .select(*cols)
        .withColumn("attr_hash", attr_hash_col())
        .withColumn(
            "valid_from",
            initial_valid_from() if initial else F.lit(snapshot_date).cast("date"),
        )
        .withColumn("first_seen_snapshot", F.lit(snapshot_date).cast("date"))
        .withColumn("valid_to", F.lit(OPEN_END).cast("date"))
        .withColumn("is_current", F.lit(True))
        # Versioned surrogate: a new version of a product is a new dimension
        # row and needs its own key. product_ndc remains the durable key.
        .withColumn("drug_key", surrogate_key("product_ndc", "valid_from"))
    )


def initialise(df: DataFrame, path: str, spark: SparkSession) -> None:
    """First snapshot: straight write, plus the unknown member."""
    unknown = _unknown_row(df, spark)
    (df.unionByName(unknown).write.format("delta")
     .mode("overwrite").option("overwriteSchema", "true").save(path))


def _unknown_row(df: DataFrame, spark: SparkSession) -> DataFrame:
    """The -1 member, so unmatched FAERS drug names still get a valid FK."""
    cols = []
    for field in df.schema.fields:
        if field.name == "drug_key":
            cols.append(F.lit(-1).cast(field.dataType).alias(field.name))
        elif field.name == "product_ndc":
            cols.append(F.lit("UNKNOWN").cast(field.dataType).alias(field.name))
        elif field.name == "valid_from":
            cols.append(F.lit("1900-01-01").cast(field.dataType).alias(field.name))
        elif field.name == "valid_to":
            cols.append(F.lit(OPEN_END).cast(field.dataType).alias(field.name))
        elif field.name == "is_current":
            cols.append(F.lit(True).cast(field.dataType).alias(field.name))
        else:
            cols.append(F.lit(None).cast(field.dataType).alias(field.name))
    return spark.range(1).select(*cols)


def apply_snapshot(spark: SparkSession, incoming: DataFrame, path: str,
                   snapshot_date: str) -> dict:
    """Close changed versions and insert their replacements, atomically."""
    target = DeltaTable.forPath(spark, path)
    current = target.toDF().filter(F.col("is_current") & (F.col("drug_key") != -1))

    changed = (
        incoming.alias("i")
        .join(current.alias("c"), "product_ndc")
        .where(F.col("i.attr_hash") != F.col("c.attr_hash"))
        .select("i.*")
    )
    n_changed = changed.count()
    n_incoming = incoming.count()
    n_current = current.count()
    n_new = (incoming.join(current.select("product_ndc"), "product_ndc", "left_anti")).count()

    # Pass one keyed normally so it matches and closes; pass two keyed null so
    # it cannot match and is therefore inserted as the new current version.
    staged = (
        incoming.withColumn("merge_key", F.col("product_ndc"))
        .unionByName(changed.withColumn("merge_key", F.lit(None).cast("string")))
    )

    (
        target.alias("t")
        .merge(staged.alias("s"),
               "t.product_ndc = s.merge_key AND t.is_current = true AND t.drug_key <> -1")
        .whenMatchedUpdate(
            condition="t.attr_hash <> s.attr_hash",
            set={"is_current": F.lit(False), "valid_to": F.col("s.valid_from")},
        )
        .whenNotMatchedInsert(values={
            **{c: f"s.{c}" for c in ["product_ndc", "attr_hash", "drug_key",
                                     "valid_from", "valid_to",
                                     "first_seen_snapshot"] + TRACKED + CARRIED},
            "is_current": F.lit(True),
        })
        .execute()
    )

    return {
        "incoming_products": n_incoming,
        "current_before": n_current,
        "changed_products": n_changed,
        "new_products": n_new,
    }


def derive_second_snapshot(ref: DataFrame, as_of: str) -> DataFrame:
    """Build an as-of view from marketing_end_date.

    A product whose marketing ended before `as_of` genuinely presents different
    attributes at that date. This exercises the SCD2 path against real changes
    in real data, but the *comparison* is derived rather than observed, and it
    is labelled that way everywhere it appears.
    """
    ended = (F.col("marketing_end_date").isNotNull()
             & (F.col("marketing_end_date") <= F.lit(as_of.replace("-", ""))))
    return ref.withColumn(
        "marketing_category",
        F.when(ended, F.lit("MARKETING ENDED")).otherwise(F.col("marketing_category")),
    )


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--snapshot", help="apply only this snapshot date")
    ap.add_argument("--derive-second", metavar="AS_OF",
                    help="derive a second as-of snapshot, e.g. 2026-09-30")
    args = ap.parse_args()

    spark = get_spark("gold_scd2_dim_drug")
    batch_id = new_batch_id("scd2_")
    ref_path = table_path("silver", "drug_reference")
    if not delta_exists(spark, ref_path):
        print("silver.drug_reference missing", file=sys.stderr)
        spark.stop()
        return 1

    ref_all = read_delta(spark, ref_path)
    snapshots = ([args.snapshot] if args.snapshot else
                 sorted(r[0] for r in ref_all.select("_snapshot_date").distinct().collect()))
    dim_path = table_path("gold", "dim_drug")

    print("gold.dim_drug (SCD type 2)")
    print(f"  snapshots available: {snapshots}")
    if len(snapshots) < 2 and not args.derive_second:
        print("  NOTE: one snapshot only, so this produces one version per product")
        print("        and no observed history. Re-run ingest/download_ndc.py after")
        print("        real time has passed, or use --derive-second to exercise the")
        print("        logic against a derived comparison.")

    for snap in snapshots:
        ref = ref_all.filter(F.col("_snapshot_date") == snap)
        is_initial = not delta_exists(spark, dim_path)
        incoming = prepare_snapshot(ref, snap, initial=is_initial)

        if is_initial:
            initialise(incoming, dim_path, spark)
            n = read_delta(spark, dim_path).count()
            print(f"  [{snap}] initialised with {n:,} rows")
            record(spark, run_id=batch_id, layer="gold", stage="scd2",
                   table_name="dim_drug", partition_scope=f"snapshot={snap}",
                   values={"rows_total": n, "changed_products": 0, "new_products": n})
            continue

        stats = apply_snapshot(spark, incoming, dim_path, snap)
        total = read_delta(spark, dim_path).count()
        print(f"  [{snap}] {stats['changed_products']:,} changed, "
              f"{stats['new_products']:,} new, dim now {total:,} rows")
        record(spark, run_id=batch_id, layer="gold", stage="scd2",
               table_name="dim_drug", partition_scope=f"snapshot={snap}",
               values={**stats, "rows_total": total})

    # ------------------------------------------------------ derived option --
    if args.derive_second:
        as_of = args.derive_second
        base = ref_all.filter(F.col("_snapshot_date") == max(snapshots))
        derived = derive_second_snapshot(base, as_of)
        incoming = prepare_snapshot(derived, as_of)
        stats = apply_snapshot(spark, incoming, dim_path, as_of)
        total = read_delta(spark, dim_path).count()
        print(f"  [{as_of}] DERIVED (not observed): "
              f"{stats['changed_products']:,} changed, dim now {total:,} rows")
        record(spark, run_id=batch_id, layer="gold", stage="scd2_derived",
               table_name="dim_drug", partition_scope=f"snapshot={as_of}",
               values={**stats, "rows_total": total},
               detail={"derived": True,
                       "note": "second snapshot derived from marketing_end_date, "
                               "not an observed change"})

    # ------------------------------------------------------------- checks ---
    dim = read_delta(spark, dim_path)
    multi_current = (dim.filter(F.col("is_current"))
                     .groupBy("product_ndc").count()
                     .filter(F.col("count") > 1).count())
    print(f"  DQ07 products with more than one current row: {multi_current}")
    if multi_current:
        print("  SCD2 CONTRACT VIOLATED", file=sys.stderr)
        spark.stop()
        return 1

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
