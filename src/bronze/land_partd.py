"""Land one Part D data year into bronze.

Usage:
    python src/bronze/land_partd.py --year 2024

Same contract as the FAERS lander: everything string, nothing dropped, full
ingestion metadata, partition-scoped write. The differences are all in the
source format rather than the approach.

Part D is comma separated and genuinely quoted, because prescriber and drug
names contain commas. That is the opposite of FAERS, where quote handling has to
be switched off entirely. Getting this backwards does not raise an error, it
just silently mangles rows, which is why it is a parameter rather than a
constant.

The other thing worth knowing here: the file is one row per prescriber per drug
per year. CMS aggregates before publishing. It is not claim level, and nothing
downstream should imply that it is.
"""
from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F

from src.bronze.land import corrupt_stats, land
from src.common.io import new_batch_id, table_path, write_delta_partition
from src.common.metrics import record
from src.common.spark import data_dir, get_spark

PARTITION_KEY = "_data_year"

# Directory name under data/partd -> bronze table name.
DATASETS = {
    "prescriber_drug": "partd_prescriber_drug",
    "spending": "partd_spending",
    "geography_drug": "partd_geography_drug",
}


def manifest_hash(filename: str) -> str:
    manifest = Path(__file__).resolve().parents[2] / "data" / "_manifest.csv"
    if manifest.exists():
        with manifest.open(newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                if row["filename"] == filename:
                    return row["sha256"]
    return "UNKNOWN"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--year", type=int, required=True)
    ap.add_argument("--datasets", default="all")
    args = ap.parse_args()

    year = str(args.year)
    keys = list(DATASETS) if args.datasets == "all" else \
        [k.strip() for k in args.datasets.split(",")]

    spark = get_spark(f"bronze_partd_{year}")
    batch_id = new_batch_id("partd_")
    print(f"bronze Part D {year}")
    print(f"  batch: {batch_id}")

    for key in keys:
        src_dir = data_dir() / "partd" / key / f"data_year={year}"
        csvs = sorted(src_dir.glob("*.csv")) if src_dir.is_dir() else []
        if not csvs:
            # Spending by Drug ships as a single multi-year file rather than one
            # file per year, so its absence for a given year is expected and not
            # an error.
            print(f"  [{key}] no file for {year} - skipped")
            continue
        src = csvs[0]

        df, business_cols = land(
            spark, src,
            source_system=f"cms_partd_{key}",
            file_hash=manifest_hash(src.name),
            batch_id=batch_id,
            sep=",",
            quote='"',
            escape='"',
            encoding="ISO-8859-1",
        )
        df = df.withColumn(PARTITION_KEY, F.lit(year)).cache()
        stats = corrupt_stats(df)

        tgt = table_path("bronze", DATASETS[key])
        write_delta_partition(df, tgt, PARTITION_KEY, year, merge_schema=True)

        print(f"  [{key}] {stats['rows_total']:,} rows, "
              f"{stats['rows_corrupt']:,} corrupt "
              f"({stats['corrupt_pct']:.4f}%), {len(business_cols)} columns")
        record(
            spark,
            run_id=batch_id, layer="bronze", stage="land",
            table_name=DATASETS[key], partition_scope=f"{PARTITION_KEY}={year}",
            values={
                "rows_total": stats["rows_total"],
                "rows_corrupt": stats["rows_corrupt"],
                "corrupt_pct": stats["corrupt_pct"],
                "column_count": len(business_cols),
            },
            detail={"columns": business_cols, "source_file": str(src)},
        )
        df.unpersist()

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
