"""Work out why the RxNav step added so little.

Usage:
    python scripts/inspect_rxnav_yield.py

The fuzzy step resolved 3,606 of 4,004 looked-up terms to an RxCUI, and then
moved the overall match rate by 0.08 percentage points. Those two numbers are
hard to reconcile, so something in between is losing almost everything and I
want to know which link it is before I write anything about it.

The chain is: term -> RxCUI (RxNav) -> product_ndc (NDC directory openfda.rxcui)
-> dim_drug. Each hop can drop rows and only one of them is RxNav's doing.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from src.common.io import read_delta, table_path
from src.common.spark import data_dir, get_spark


def main() -> int:
    spark = get_spark("inspect_rxnav", driver_mem="4g")

    cache_file = data_dir() / "rxnav" / "approximate_cache.json"
    cache = json.loads(cache_file.read_text(encoding="utf-8"))

    total = len(cache)
    with_candidates = {t: v for t, v in cache.items() if v.get("candidates")}
    rxcuis = set()
    for v in with_candidates.values():
        for c in v["candidates"]:
            if c.get("rxcui"):
                rxcuis.add(str(c["rxcui"]))

    print(f"rxnav cache          : {total:,} terms")
    print(f"  with a candidate   : {len(with_candidates):,}")
    print(f"  distinct rxcuis    : {len(rxcuis):,}")

    ref = read_delta(spark, table_path("silver", "drug_reference"))
    latest = ref.agg(F.max("_snapshot_date")).collect()[0][0]
    ref = ref.filter(F.col("_snapshot_date") == latest)

    ref_total = ref.count()
    ref_with_rxcui = ref.filter(F.col("rxcui").isNotNull()).count()
    print(f"\nNDC directory        : {ref_total:,} rows")
    print(f"  carrying an rxcui  : {ref_with_rxcui:,} "
          f"({100.0*ref_with_rxcui/ref_total:.2f}%)")

    ndc_rxcuis = {r[0] for r in
                  ref.filter(F.col("rxcui").isNotNull())
                     .select("rxcui").distinct().collect()}
    print(f"  distinct rxcuis    : {len(ndc_rxcuis):,}")

    overlap = rxcuis & ndc_rxcuis
    print(f"\noverlap              : {len(overlap):,} of {len(rxcuis):,} RxNav "
          f"rxcuis appear in the NDC directory "
          f"({100.0*len(overlap)/len(rxcuis):.1f}%)")

    if len(overlap) < len(rxcuis) * 0.5:
        print("\n  So the loss is at the RxCUI -> product_ndc hop, not at RxNav.")
        print("  RxNav resolves the name to an RxNorm concept perfectly well; the")
        print("  NDC directory just does not carry that concept id on a product.")

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
