"""Land one FAERS quarter into bronze.

Usage:
    python src/bronze/land_faers.py --quarter 2024Q2

One Delta table per FAERS ASCII table, all partitioned by _ingest_quarter, all
written with replaceWhere scoped to the quarter being processed. Re-running a
quarter rewrites only that quarter, which is what makes the Airflow task safe to
retry and the eight-quarter backfill safe to run.

Schema drift is expected here rather than treated as an error. FAERS has changed
column sets between quarters, so bronze writes with mergeSchema. That would be
the wrong choice downstream, where a schema change should break the build, but
in bronze the job is to accept what arrived and record what it was.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F

from src.bronze.land import corrupt_stats, land
from src.common.io import new_batch_id, table_path, write_delta_partition
from src.common.metrics import record
from src.common.spark import data_dir, get_spark

PARTITION_KEY = "_ingest_quarter"

# The seven ASCII tables. Each is one row per something different, and silver is
# where that gets sorted out; bronze just lands all of them the same way.
FAERS_TABLES = {
    "demo": "one row per case version: demographics, event dates, reporter",
    "drug": "one row per drug per case: the free-text drugname lives here",
    "reac": "one row per reported reaction (MedDRA preferred term)",
    "outc": "one row per outcome code (death, hospitalisation, ...)",
    "indi": "one row per indication, i.e. why the drug was given",
    "ther": "one row per therapy start/end period",
    "rpsr": "one row per report source",
    "delete": "case ids FDA withdrew this quarter",
}

# The deleted-cases file has no header: line one is a single space and every
# line after it is a bare case id. Everything else is properly headed, so this
# is the one table that needs its column name supplied by hand.
HEADERLESS = {"delete": ["caseid"]}


def quarter_dir(quarter: str) -> Path:
    return data_dir() / "faers" / f"quarter={quarter}"


def file_hash_for(quarter: str) -> str:
    """Pull the zip's SHA-256 out of the download manifest.

    This is the link that makes lineage real: the hash recorded at download time
    travels onto every bronze row, so any gold row can be walked back to the
    exact file it came from.
    """
    import csv

    manifest = Path(__file__).resolve().parents[2] / "data" / "_manifest.csv"
    want = f"faers_ascii_{quarter.lower()}.zip"
    if manifest.exists():
        with manifest.open(newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                if row["filename"] == want:
                    return row["sha256"]
    return "UNKNOWN"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--quarter", required=True, help="e.g. 2024Q2")
    ap.add_argument("--tables", default="all",
                    help="comma separated subset, or all")
    args = ap.parse_args()

    quarter = args.quarter.upper()
    src_dir = quarter_dir(quarter)
    if not src_dir.is_dir():
        print(f"no extracted files for {quarter} at {src_dir}", file=sys.stderr)
        return 1

    tables = list(FAERS_TABLES) if args.tables == "all" else \
        [t.strip().lower() for t in args.tables.split(",")]

    spark = get_spark(f"bronze_faers_{quarter}")
    batch_id = new_batch_id("faers_")
    fhash = file_hash_for(quarter)

    print(f"bronze FAERS {quarter}")
    print(f"  batch  : {batch_id}")
    print(f"  source : {src_dir}")
    print(f"  sha256 : {fhash[:16]}...")

    total_rows = total_corrupt = 0
    for table in tables:
        src = src_dir / f"{table}.txt"
        if not src.exists():
            print(f"  [{table}] MISSING - skipped")
            continue

        df, business_cols = land(
            spark, src,
            source_system="faers",
            file_hash=fhash,
            batch_id=batch_id,
            sep="$",
            has_header=table not in HEADERLESS,
            columns=HEADERLESS.get(table),
        )
        df = df.withColumn(PARTITION_KEY, F.lit(quarter))

        # Counted before the write so the number describes what was read, not
        # what survived. Cached because corrupt_stats does two passes and the
        # parse is the expensive part.
        df = df.cache()
        stats = corrupt_stats(df)

        tgt = table_path("bronze", f"faers_{table}")
        write_delta_partition(df, tgt, PARTITION_KEY, quarter, merge_schema=True)

        print(f"  [{table}] {stats['rows_total']:,} rows, "
              f"{stats['rows_corrupt']:,} corrupt "
              f"({stats['corrupt_pct']:.4f}%), {len(business_cols)} columns")
        record(
            spark,
            run_id=batch_id, layer="bronze", stage="land",
            table_name=f"faers_{table}", partition_scope=f"{PARTITION_KEY}={quarter}",
            values={
                "rows_total": stats["rows_total"],
                "rows_corrupt": stats["rows_corrupt"],
                "corrupt_pct": stats["corrupt_pct"],
                "column_count": len(business_cols),
            },
            unit="rows",
            detail={"columns": business_cols, "source_file": str(src)},
        )
        total_rows += stats["rows_total"]
        total_corrupt += stats["rows_corrupt"]
        df.unpersist()

    print(f"  TOTAL  : {total_rows:,} rows, {total_corrupt:,} corrupt")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
